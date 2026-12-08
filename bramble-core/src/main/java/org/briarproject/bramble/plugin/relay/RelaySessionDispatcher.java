package org.briarproject.bramble.plugin.relay;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Routes frames from one shared Relay connection to independent sessions.
 *
 * <p>This class deliberately does not read or write the connection streams.
 * The connection reader is its sole caller of {@link #dispatch}, while the
 * connection writer is owned separately. Session callbacks are never invoked
 * while holding the dispatcher lock.</p>
 */
final class RelaySessionDispatcher {

	interface Session {
		void handleFrame(RelayFrameCodec.Frame frame) throws IOException;
		void fail(IOException exception);
	}

	interface IncomingSessionFactory {
		Session create(byte[] sessionId) throws IOException;

		/**
		 * Rejects a new OPEN. Implementations should enqueue RESET(sequence 0)
		 * with the supplied code. This callback must not perform blocking I/O.
		 */
		default void reject(byte[] sessionId,
				RelayFrameCodec.ResetCode code) throws IOException {
			// A factory may choose to silently reject when no writer is ready.
		}
	}

	private final int maxSessions;
	private final IncomingSessionFactory incomingSessionFactory;
	private final Map<SessionId, Session> sessions = new HashMap<>();
	private final Map<SessionId, Boolean> pending = new HashMap<>();

	private boolean closed;
	private IOException closeException;

	RelaySessionDispatcher(int maxSessions,
			IncomingSessionFactory incomingSessionFactory) {
		if (maxSessions <= 0) {
			throw new IllegalArgumentException("Maximum sessions must be positive");
		}
		if (incomingSessionFactory == null) throw new NullPointerException();
		this.maxSessions = maxSessions;
		this.incomingSessionFactory = incomingSessionFactory;
	}

	/**
	 * Registers a locally initiated session before its OPEN frame is queued.
	 */
	synchronized void register(byte[] sessionId, Session session)
			throws IOException {
		if (sessionId == null || session == null) throw new NullPointerException();
		if (sessionId.length != 16) {
			throw new IllegalArgumentException("Session ID must be 16 bytes");
		}
		if (closed) throw closedException();
		SessionId key = new SessionId(sessionId);
		if (sessions.containsKey(key) || pending.containsKey(key)) {
			throw new IOException("Duplicate relay session ID");
		}
		if (sessions.size() + pending.size() >= maxSessions) {
			throw new IOException("Relay session limit reached");
		}
		sessions.put(key, session);
	}

	/**
	 * Routes one complete frame. Unknown non-OPEN session IDs are ignored:
	 * replying with RESET would require guessing the peer's sequence number.
	 */
	void dispatch(RelayFrameCodec.Frame frame) throws IOException {
		if (frame == null) throw new NullPointerException();
		byte[] id = frame.getSessionId();
		SessionId key = new SessionId(id);
		Session session;
		boolean rejectForLimit = false;
		synchronized (this) {
			if (closed) throw closedException();
			session = sessions.get(key);
			if (session == null && frame.getType()
					!= RelayFrameCodec.Type.OPEN) return;
			if (session == null) {
				if (frame.getSequence() != 0) return;
				if (sessions.size() + pending.size() >= maxSessions) {
					rejectForLimit = true;
				} else if (pending.containsKey(key)) {
					return;
				} else {
					pending.put(key, Boolean.TRUE);
				}
			}
		}

		if (rejectForLimit) {
			incomingSessionFactory.reject(id.clone(),
					RelayFrameCodec.ResetCode.RESOURCE_LIMIT);
			return;
		}

		if (session == null) {
			try {
				session = incomingSessionFactory.create(id.clone());
				if (session == null) {
					incomingSessionFactory.reject(id.clone(),
							RelayFrameCodec.ResetCode.RESOURCE_LIMIT);
					synchronized (this) {
						pending.remove(key);
					}
					return;
				}
			} catch (IOException e) {
				synchronized (this) {
					pending.remove(key);
				}
				incomingSessionFactory.reject(id.clone(),
						RelayFrameCodec.ResetCode.RESOURCE_LIMIT);
				return;
			} catch (RuntimeException e) {
				synchronized (this) {
					pending.remove(key);
				}
				incomingSessionFactory.reject(id.clone(),
						RelayFrameCodec.ResetCode.RESOURCE_LIMIT);
				return;
			}
			IOException registrationFailure = null;
			synchronized (this) {
				pending.remove(key);
				if (closed) {
					registrationFailure = closedException();
				} else if (sessions.containsKey(key)) {
					registrationFailure =
							new IOException("Duplicate relay session ID");
				} else {
					sessions.put(key, session);
				}
			}
			if (registrationFailure != null) {
				safeFail(session, registrationFailure);
				throw registrationFailure;
			}
		}

		try {
			session.handleFrame(frame);
		} catch (IOException e) {
			removeSession(id, session);
			safeFail(session, e);
		} catch (RuntimeException e) {
			IOException failure = new IOException(
					"Unexpected relay session failure", e);
			removeSession(id, session);
			safeFail(session, failure);
		}
	}

	synchronized void removeSession(byte[] sessionId, Session expected) {
		if (sessionId == null || expected == null) return;
		SessionId key = new SessionId(sessionId);
		if (sessions.get(key) == expected) sessions.remove(key);
	}

	synchronized int getSessionCount() {
		return sessions.size();
	}

	synchronized boolean isClosed() {
		return closed;
	}

	/**
	 * Fails all sessions and prevents further registration or dispatch.
	 * Safe to call more than once.
	 */
	void close(IOException exception) {
		if (exception == null) throw new NullPointerException();
		List<Session> toFail;
		synchronized (this) {
			if (closed) return;
			closed = true;
			closeException = exception;
			toFail = new ArrayList<>(sessions.values());
			sessions.clear();
			pending.clear();
		}
		for (Session session : toFail) safeFail(session, exception);
	}

	void close() {
		close(new IOException("Relay connection closed"));
	}

	private static void safeFail(Session session, IOException exception) {
		try {
			session.fail(exception);
		} catch (RuntimeException ignored) {
			// Continue cleaning up other sessions if one callback misbehaves.
		}
	}

	private IOException closedException() {
		return new IOException("Relay session dispatcher is closed",
				closeException);
	}

	private static final class SessionId {
		private final byte[] bytes;
		private final int hashCode;

		private SessionId(byte[] bytes) {
			if (bytes.length != 16) {
				throw new IllegalArgumentException("Session ID must be 16 bytes");
			}
			this.bytes = bytes.clone();
			hashCode = Arrays.hashCode(this.bytes);
		}

		@Override
		public boolean equals(Object other) {
			if (this == other) return true;
			if (!(other instanceof SessionId)) return false;
			return Arrays.equals(bytes, ((SessionId) other).bytes);
		}

		@Override
		public int hashCode() {
			return hashCode;
		}
	}
}
