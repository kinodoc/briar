package org.briarproject.bramble.plugin.relay;

import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

public class RelayConnectionWriterTest {

	private static final long QUEUE_LIMIT = 1024 * 1024;

	private static byte[] id(int value) {
		byte[] id = new byte[16];
		id[15] = (byte) value;
		return id;
	}

	private static RelaySessionFlowControl flowControl(long peerLimit)
			throws IOException {
		RelaySessionFlowControl flow = new RelaySessionFlowControl(4096, 8192);
		if (peerLimit > 0) flow.setInitialPeerLimit(peerLimit);
		return flow;
	}

	private static final class CapturingOutputStream extends OutputStream {
		private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

		@Override
		public synchronized void write(int value) {
			bytes.write(value);
			notifyAll();
		}

		@Override
		public synchronized void write(byte[] buffer, int offset, int length) {
			bytes.write(buffer, offset, length);
			notifyAll();
		}

		synchronized byte[] awaitBytes(int minimum, long timeoutMillis)
				throws InterruptedException {
			long deadline = System.currentTimeMillis() + timeoutMillis;
			while (bytes.size() < minimum) {
				long remaining = deadline - System.currentTimeMillis();
				if (remaining <= 0) break;
				wait(remaining);
			}
			return bytes.toByteArray();
		}
	}

	private static final class BlockingOutputStream extends OutputStream {
		private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		private final CountDownLatch entered = new CountDownLatch(1);
		private final CountDownLatch release = new CountDownLatch(1);
		private boolean blockFirstWrite = true;

		@Override
		public void write(int value) throws IOException {
			write(new byte[] {(byte) value}, 0, 1);
		}

		@Override
		public void write(byte[] buffer, int offset, int length)
				throws IOException {
			if (blockFirstWrite) {
				blockFirstWrite = false;
				entered.countDown();
				try {
					if (!release.await(5, TimeUnit.SECONDS)) {
						throw new IOException("Timed out waiting to release writer");
					}
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					throw new IOException(e);
				}
			}
			synchronized (bytes) {
				bytes.write(buffer, offset, length);
				bytes.notifyAll();
			}
		}

		byte[] awaitBytes(int minimum) throws InterruptedException {
			synchronized (bytes) {
				long deadline = System.currentTimeMillis() + 5000;
				while (bytes.size() < minimum) {
					long remaining = deadline - System.currentTimeMillis();
					if (remaining <= 0) break;
					bytes.wait(remaining);
				}
				return bytes.toByteArray();
			}
		}
	}

	private static List<RelayFrameCodec.Frame> decode(byte[] bytes)
			throws IOException {
		List<RelayFrameCodec.Frame> frames = new ArrayList<>();
		ByteArrayInputStream input = new ByteArrayInputStream(bytes);
		RelayFrameCodec.Frame frame;
		while ((frame = RelayFrameCodec.readFrame(input)) != null) {
			frames.add(frame);
		}
		return frames;
	}

	@Test
	public void sendsOpenBeforeDataAndAssignsContiguousSequences()
			throws Exception {
		CapturingOutputStream output = new CapturingOutputStream();
		RelayConnectionWriter writer = new RelayConnectionWriter(output,
				exception -> fail(exception.getMessage()),
				QUEUE_LIMIT, QUEUE_LIMIT * 2, 32);
		byte[] sessionId = id(1);
		RelaySessionFlowControl flow = flowControl(0);
		writer.registerSession(sessionId, flow);
		writer.enqueueOpen(sessionId, 4096);
		writer.enqueueData(sessionId, new byte[] {1, 2, 3});

		// DATA must remain queued until the peer's initial window is known.
		byte[] firstBytes = output.awaitBytes(42, 2000);
		assertEquals(42, firstBytes.length);
		flow.setInitialPeerLimit(4096);
		writer.signalWindowUpdate();
		byte[] allBytes = output.awaitBytes(79, 2000);
		List<RelayFrameCodec.Frame> frames = decode(allBytes);

		assertEquals(2, frames.size());
		assertEquals(RelayFrameCodec.Type.OPEN, frames.get(0).getType());
		assertEquals(0, frames.get(0).getSequence());
		assertEquals(RelayFrameCodec.Type.DATA, frames.get(1).getType());
		assertEquals(1, frames.get(1).getSequence());
		writer.close();
	}

	@Test
	public void priorityControlDoesNotCreateSequenceGaps()
			throws Exception {
		CapturingOutputStream output = new CapturingOutputStream();
		RelayConnectionWriter writer = new RelayConnectionWriter(output,
				exception -> fail(exception.getMessage()),
				QUEUE_LIMIT, QUEUE_LIMIT * 2, 32);
		byte[] sessionId = id(2);
		RelaySessionFlowControl flow = flowControl(0);
		writer.registerSession(sessionId, flow);
		writer.enqueueOpen(sessionId, 4096);
		writer.enqueueData(sessionId, new byte[] {7});
		writer.enqueueAck(sessionId, 8192);

		// Do not decode a live, growing byte stream: the next frame may be
		// partially written when this snapshot is taken.
		byte[] firstBytes = output.awaitBytes(42, 2000);
		assertTrue(firstBytes.length >= 42);

		flow.setInitialPeerLimit(4096);
		writer.signalWindowUpdate();
		byte[] allBytes = output.awaitBytes(119, 2000);
		List<RelayFrameCodec.Frame> frames = decode(allBytes);

		assertEquals(3, frames.size());
		assertEquals(RelayFrameCodec.Type.OPEN, frames.get(0).getType());
		assertEquals(RelayFrameCodec.Type.ACK, frames.get(1).getType());
		assertEquals(RelayFrameCodec.Type.DATA, frames.get(2).getType());
		assertEquals(0, frames.get(0).getSequence());
		assertEquals(1, frames.get(1).getSequence());
		assertEquals(2, frames.get(2).getSequence());
		writer.close();
	}

	@Test
	public void coalescesQueuedAckToNewestWindow() throws Exception {
		BlockingOutputStream output = new BlockingOutputStream();
		RelayConnectionWriter writer = new RelayConnectionWriter(output,
				exception -> fail(exception.getMessage()),
				QUEUE_LIMIT, QUEUE_LIMIT * 2, 32);
		byte[] sessionId = id(3);
		writer.registerSession(sessionId, flowControl(4096));
		writer.enqueueOpen(sessionId, 4096);
		assertTrue(output.entered.await(2, TimeUnit.SECONDS));

		writer.enqueueAck(sessionId, 8192);
		writer.enqueueAck(sessionId, 12288);
		output.release.countDown();
		byte[] bytes = output.awaitBytes(84);
		List<RelayFrameCodec.Frame> frames = decode(bytes);

		assertEquals(2, frames.size());
		assertEquals(RelayFrameCodec.Type.OPEN, frames.get(0).getType());
		assertEquals(RelayFrameCodec.Type.ACK, frames.get(1).getType());
		assertEquals(12288,
				RelayFrameCodec.decodeWindow(frames.get(1).getPayload()));
		writer.close();
	}

	@Test
	public void closeIsQueuedAfterPreviouslyAcceptedData() throws Exception {
		CapturingOutputStream output = new CapturingOutputStream();
		RelayConnectionWriter writer = new RelayConnectionWriter(output,
				exception -> fail(exception.getMessage()),
				QUEUE_LIMIT, QUEUE_LIMIT * 2, 32);
		byte[] sessionId = id(4);
		writer.registerSession(sessionId, flowControl(4096));
		writer.enqueueOpen(sessionId, 4096);
		writer.enqueueData(sessionId, new byte[] {1, 2});
		writer.enqueueClose(sessionId);

		byte[] bytes = output.awaitBytes(112, 2000);
		List<RelayFrameCodec.Frame> frames = decode(bytes);
		assertEquals(3, frames.size());
		assertEquals(RelayFrameCodec.Type.OPEN, frames.get(0).getType());
		assertEquals(RelayFrameCodec.Type.DATA, frames.get(1).getType());
		assertEquals(RelayFrameCodec.Type.CLOSE, frames.get(2).getType());
		assertEquals(0, frames.get(0).getSequence());
		assertEquals(1, frames.get(1).getSequence());
		assertEquals(2, frames.get(2).getSequence());
		writer.close();
	}

	@Test
	public void tlsWriteFailureFailsParentConnection() throws Exception {
		CountDownLatch failed = new CountDownLatch(1);
		RelayConnectionWriter writer = new RelayConnectionWriter(
				new OutputStream() {
					@Override
					public void write(int value) throws IOException {
						throw new IOException("synthetic TLS failure");
					}
				}, exception -> {
					assertEquals("synthetic TLS failure", exception.getMessage());
					failed.countDown();
				}, QUEUE_LIMIT, QUEUE_LIMIT * 2, 32);
		byte[] sessionId = id(5);
		writer.registerSession(sessionId, flowControl(4096));
		writer.enqueueOpen(sessionId, 4096);

		assertTrue(failed.await(2, TimeUnit.SECONDS));
		try {
			writer.enqueueAck(sessionId, 8192);
			fail();
		} catch (IOException expected) {
			assertTrue(expected.getMessage().contains("closed"));
		}
		writer.close();
	}
}
