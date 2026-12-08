package org.briarproject.bramble.plugin.relay;

import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The sole writer for one multiplexed Relay TLS connection.
 *
 * <p>Producers enqueue frame intents. This class assigns per-session sequence
 * numbers when intents are selected for transmission, so priority control
 * frames cannot introduce sequence gaps by overtaking queued DATA.</p>
 */
final class RelayConnectionWriter implements AutoCloseable {

	interface FailureHandler {
		void onConnectionFailure(IOException exception);
	}

	private static final int MAX_CONTROL_BURST = 8;
	private static final int MAX_BATCH_FRAMES = 16;

	private final OutputStream output;
	private final FailureHandler failureHandler;
	private final long maxQueuedBytesPerSession;
	private final long maxQueuedBytesTotal;
	private final int maxControlFrames;
	private final Object lock = new Object();
	private final Map<SessionKey, SessionQueue> sessions = new HashMap<>();
	private final List<SessionQueue> sessionOrder = new ArrayList<>();

	private long queuedBytesTotal;
	private int queuedControlFrames;
	private int dataCursor;
	private int controlCursor;
	private int controlBurst;
	private boolean closed;
	private IOException failure;
	private final Thread writerThread;

	RelayConnectionWriter(OutputStream output, FailureHandler failureHandler,
			long maxQueuedBytesPerSession, long maxQueuedBytesTotal,
			int maxControlFrames) {
		if (output == null || failureHandler == null) {
			throw new NullPointerException();
		}
		if (maxQueuedBytesPerSession <= 0
				|| maxQueuedBytesTotal < maxQueuedBytesPerSession
				|| maxControlFrames <= 0) {
			throw new IllegalArgumentException("Invalid relay writer limits");
		}
		this.output = output;
		this.failureHandler = failureHandler;
		this.maxQueuedBytesPerSession = maxQueuedBytesPerSession;
		this.maxQueuedBytesTotal = maxQueuedBytesTotal;
		this.maxControlFrames = maxControlFrames;
		writerThread = new Thread(this::runWriter, "RelayConnectionWriter");
		writerThread.setDaemon(true);
		writerThread.start();
	}

	void registerSession(byte[] sessionId,
			RelaySessionFlowControl flowControl) throws IOException {
		if (sessionId == null || flowControl == null) {
			throw new NullPointerException();
		}
		SessionKey key = new SessionKey(sessionId);
		synchronized (lock) {
			checkOpen();
			if (sessions.containsKey(key)) {
				throw new IOException("Duplicate relay writer session");
			}
			SessionQueue queue = new SessionQueue(key, flowControl);
			sessions.put(key, queue);
			sessionOrder.add(queue);
			lock.notifyAll();
		}
	}

	void enqueueOpen(byte[] sessionId, long receiveLimit)
			throws IOException {
		enqueueControl(sessionId, RelayFrameCodec.Type.OPEN,
				RelayFrameCodec.encodeWindow(receiveLimit));
	}

	void enqueueAck(byte[] sessionId, long receiveLimit)
			throws IOException {
		enqueueControl(sessionId, RelayFrameCodec.Type.ACK,
				RelayFrameCodec.encodeWindow(receiveLimit));
	}

	void enqueueReset(byte[] sessionId, RelayFrameCodec.ResetCode code)
			throws IOException {
		if (code == null) throw new NullPointerException();
		synchronized (lock) {
			checkOpen();
			SessionQueue queue = requireSession(sessionId);
			if (queue.resetQueued) return;
			discardQueuedIntents(queue);
			addControl(queue, RelayFrameCodec.Type.RESET,
					RelayFrameCodec.encodeResetCode(code), false);
			queue.resetQueued = true;
			lock.notifyAll();
		}
	}

	private void enqueueControl(byte[] sessionId, RelayFrameCodec.Type type,
			byte[] payload) throws IOException {
		synchronized (lock) {
			checkOpen();
			SessionQueue queue = requireSession(sessionId);
			if (queue.resetQueued || queue.removed) {
				throw new IOException("Relay session is being reset or removed");
			}
			if (type == RelayFrameCodec.Type.OPEN
					&& (queue.openQueued || queue.openSent)) {
				throw new IOException("Relay OPEN already queued");
			}
			if (type == RelayFrameCodec.Type.ACK && queue.pendingAck != null) {
				queue.pendingAck.payload = payload.clone();
				lock.notifyAll();
				return;
			}
			addControl(queue, type, payload, type == RelayFrameCodec.Type.ACK);
			if (type == RelayFrameCodec.Type.OPEN) queue.openQueued = true;
			lock.notifyAll();
		}
	}

	private void addControl(SessionQueue queue, RelayFrameCodec.Type type,
			byte[] payload, boolean coalescibleAck) throws IOException {
		if (queuedControlFrames >= maxControlFrames) {
			throw new IOException("Relay control queue is full");
		}
		OutboundIntent intent = new OutboundIntent(type, payload);
		queue.controls.addLast(intent);
		queuedControlFrames++;
		if (coalescibleAck) queue.pendingAck = intent;
	}

	/**
	 * Blocks only while this session or the connection has exhausted its
	 * bounded outbound DATA queue. Peer flow-control credit is checked later
	 * by the writer, immediately before transmission.
	 */
	void enqueueData(byte[] sessionId, byte[] payload)
			throws IOException, InterruptedException {
		if (payload == null) throw new NullPointerException();
		if (payload.length == 0
				|| payload.length > RelayFrameCodec.MAX_PAYLOAD_BYTES) {
			throw new IllegalArgumentException("Invalid relay DATA length");
		}
		byte[] copy = payload.clone();
		synchronized (lock) {
			SessionQueue queue = requireSession(sessionId);
			while (!closed && !queue.removed && !queue.resetQueued
					&& !queue.closeQueued
					&& (copy.length > maxQueuedBytesPerSession - queue.queuedBytes
					|| copy.length > maxQueuedBytesTotal - queuedBytesTotal)) {
				lock.wait();
			}
			checkOpen();
			if (queue.removed || queue.resetQueued || queue.closeQueued) {
				throw new IOException("Relay session output is closed");
			}
			queue.data.addLast(new OutboundIntent(
					RelayFrameCodec.Type.DATA, copy));
			queue.queuedBytes += copy.length;
			queuedBytesTotal += copy.length;
			lock.notifyAll();
		}
	}

	/** Queues CLOSE behind all DATA already accepted for this session. */
	void enqueueClose(byte[] sessionId) throws IOException {
		synchronized (lock) {
			checkOpen();
			SessionQueue queue = requireSession(sessionId);
			if (queue.resetQueued) return;
			if (queue.closeQueued) return;
			queue.closeQueued = true;
			queue.data.addLast(new OutboundIntent(
					RelayFrameCodec.Type.CLOSE, new byte[0]));
			lock.notifyAll();
		}
	}

	/**
	 * Call after processing a peer ACK/window update so sessions blocked only
	 * by flow-control credit are reconsidered immediately.
	 */
	void signalWindowUpdate() {
		synchronized (lock) {
			lock.notifyAll();
		}
	}

	void unregisterSession(byte[] sessionId) {
		if (sessionId == null) return;
		synchronized (lock) {
			SessionQueue queue = sessions.remove(new SessionKey(sessionId));
			if (queue == null) return;
			queue.removed = true;
			discardQueuedIntents(queue);
			sessionOrder.remove(queue);
			if (dataCursor >= sessionOrder.size()) dataCursor = 0;
			if (controlCursor >= sessionOrder.size()) controlCursor = 0;
			lock.notifyAll();
		}
	}

	private void runWriter() {
		int batchFrames = 0;
		try {
			while (true) {
				RelayFrameCodec.Frame frame;
				boolean flushOnly = false;
				synchronized (lock) {
					frame = selectNextFrame();
					while (!closed && frame == null && batchFrames == 0) {
						lock.wait();
						frame = selectNextFrame();
					}
					if (closed) break;
					if (frame == null) flushOnly = true;
				}
				if (flushOnly) {
					output.flush();
					batchFrames = 0;
					continue;
				}
				RelayFrameCodec.writeFrame(output, frame, false);
				batchFrames++;
				if (batchFrames >= MAX_BATCH_FRAMES) {
					output.flush();
					batchFrames = 0;
				}
			}
			// close() may be called with a partially filled batch.
			if (batchFrames > 0) output.flush();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			failConnection(new IOException("Relay writer interrupted", e));
		} catch (IOException | RuntimeException e) {
			failConnection(e instanceof IOException
					? (IOException) e
					: new IOException("Unexpected relay writer failure", e));
		}
	}

	/**
	 * Selects one intent and assigns its sequence while holding the writer
	 * lock. Returns null when no control or credit-eligible DATA is available.
	 */
	private RelayFrameCodec.Frame selectNextFrame() throws IOException {
		boolean dataAvailable = hasEligibleData();
		OutboundSelection selection = null;
		if (controlBurst < MAX_CONTROL_BURST || !dataAvailable) {
			selection = selectControl();
		}
		if (selection == null) {
			selection = selectData();
			if (selection != null) controlBurst = 0;
		}
		if (selection == null) selection = selectControl();
		if (selection == null) return null;

		SessionQueue queue = selection.queue;
		if (queue.sequenceExhausted) {
			throw new IOException("Relay session sequence exhausted");
		}
		long sequence = queue.nextSequence;
		if (sequence == Long.MAX_VALUE) queue.sequenceExhausted = true;
		else queue.nextSequence++;
		if (selection.intent.type == RelayFrameCodec.Type.OPEN) {
			queue.openQueued = false;
			queue.openSent = true;
		}
		if ((selection.intent.type == RelayFrameCodec.Type.OPEN
				|| selection.intent.type == RelayFrameCodec.Type.ACK)
				&& !queue.initialFrameSent) {
			queue.initialFrameSent = true;
		}
		if (selection.intent == queue.pendingAck) queue.pendingAck = null;
		return new RelayFrameCodec.Frame(selection.intent.type,
				queue.key.bytes, sequence, selection.intent.payload);
	}

	private OutboundSelection selectControl() {
		int size = sessionOrder.size();
		if (size == 0) return null;
		for (int i = 0; i < size; i++) {
			int index = (controlCursor + i) % size;
			SessionQueue queue = sessionOrder.get(index);
			OutboundIntent intent = queue.controls.pollFirst();
			if (intent == null) continue;
			controlCursor = (index + 1) % size;
			queuedControlFrames--;
			controlBurst++;
			return new OutboundSelection(queue, intent);
		}
		return null;
	}

	private boolean hasEligibleData() {
		int size = sessionOrder.size();
		for (int i = 0; i < size; i++) {
			SessionQueue queue = sessionOrder.get((dataCursor + i) % size);
			if (!queue.initialFrameSent) continue;
			OutboundIntent intent = queue.data.peekFirst();
			if (intent == null) continue;
			if (intent.type == RelayFrameCodec.Type.CLOSE) return true;
			if (queue.flowControl.getPeerLimit()
					> queue.flowControl.getSentBytes()) return true;
		}
		return false;
	}

	private OutboundSelection selectData() {
		int size = sessionOrder.size();
		if (size == 0) return null;
		for (int i = 0; i < size; i++) {
			int index = (dataCursor + i) % size;
			SessionQueue queue = sessionOrder.get(index);
			if (!queue.initialFrameSent) continue;
			OutboundIntent intent = queue.data.peekFirst();
			if (intent == null) continue;
			if (intent.type == RelayFrameCodec.Type.DATA) {
				boolean reserved;
				try {
					reserved = queue.flowControl.tryReserveOutgoing(
							intent.payload.length);
				} catch (IOException e) {
					// An uninitialized peer window is not a connection failure.
					continue;
				}
				if (!reserved) continue;
			}
			queue.data.removeFirst();
			if (intent.type == RelayFrameCodec.Type.DATA) {
				queue.queuedBytes -= intent.payload.length;
				queuedBytesTotal -= intent.payload.length;
			}
			dataCursor = (index + 1) % size;
			lock.notifyAll();
			return new OutboundSelection(queue, intent);
		}
		return null;
	}

	private SessionQueue requireSession(byte[] sessionId) throws IOException {
		if (sessionId == null) throw new NullPointerException();
		SessionQueue queue = sessions.get(new SessionKey(sessionId));
		if (queue == null) throw new IOException("Unknown relay writer session");
		return queue;
	}

	private void discardQueuedIntents(SessionQueue queue) {
		queuedBytesTotal -= queue.queuedBytes;
		queue.queuedBytes = 0;
		queue.data.clear();
		queuedControlFrames -= queue.controls.size();
		queue.controls.clear();
		queue.pendingAck = null;
		queue.openQueued = false;
	}

	private void checkOpen() throws IOException {
		if (closed) {
			throw new IOException("Relay connection writer is closed", failure);
		}
	}

	private void failConnection(IOException exception) {
		boolean notify;
		synchronized (lock) {
			notify = !closed;
			closed = true;
			failure = exception;
			queuedBytesTotal = 0;
			queuedControlFrames = 0;
			for (SessionQueue queue : sessionOrder) {
				queue.data.clear();
				queue.controls.clear();
				queue.queuedBytes = 0;
				queue.pendingAck = null;
			}
			lock.notifyAll();
		}
		if (notify) {
			try {
				failureHandler.onConnectionFailure(exception);
			} catch (RuntimeException ignored) {
				// The parent connection is already marked failed.
			}
		}
	}

	@Override
	public void close() {
		synchronized (lock) {
			if (closed) return;
			closed = true;
			queuedBytesTotal = 0;
			queuedControlFrames = 0;
			for (SessionQueue queue : sessionOrder) {
				queue.data.clear();
				queue.controls.clear();
				queue.queuedBytes = 0;
				queue.pendingAck = null;
			}
			lock.notifyAll();
		}
	}

	private static final class SessionQueue {
		private final SessionKey key;
		private final RelaySessionFlowControl flowControl;
		private final ArrayDeque<OutboundIntent> controls = new ArrayDeque<>();
		private final ArrayDeque<OutboundIntent> data = new ArrayDeque<>();
		private long queuedBytes;
		private long nextSequence;
		private boolean sequenceExhausted;
		private boolean openQueued;
		private boolean openSent;
		private boolean initialFrameSent;
		private boolean closeQueued;
		private boolean resetQueued;
		private boolean removed;
		private OutboundIntent pendingAck;

		private SessionQueue(SessionKey key,
				RelaySessionFlowControl flowControl) {
			this.key = key;
			this.flowControl = flowControl;
		}
	}

	private static final class OutboundIntent {
		private final RelayFrameCodec.Type type;
		private byte[] payload;

		private OutboundIntent(RelayFrameCodec.Type type, byte[] payload) {
			this.type = type;
			this.payload = payload.clone();
		}
	}

	private static final class OutboundSelection {
		private final SessionQueue queue;
		private final OutboundIntent intent;

		private OutboundSelection(SessionQueue queue, OutboundIntent intent) {
			this.queue = queue;
			this.intent = intent;
		}
	}

	private static final class SessionKey {
		private final byte[] bytes;
		private final int hashCode;

		private SessionKey(byte[] bytes) {
			if (bytes.length != 16) {
				throw new IllegalArgumentException("Session ID must be 16 bytes");
			}
			this.bytes = bytes.clone();
			hashCode = Arrays.hashCode(this.bytes);
		}

		@Override
		public boolean equals(Object other) {
			return this == other || other instanceof SessionKey
					&& Arrays.equals(bytes, ((SessionKey) other).bytes);
		}

		@Override
		public int hashCode() {
			return hashCode;
		}
	}
}
