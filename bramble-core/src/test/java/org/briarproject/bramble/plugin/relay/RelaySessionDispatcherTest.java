package org.briarproject.bramble.plugin.relay;

import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.*;

public class RelaySessionDispatcherTest {

	private static byte[] id(int value) {
		byte[] id = new byte[16];
		id[15] = (byte) value;
		return id;
	}

	private static RelayFrameCodec.Frame data(byte[] id, long sequence) {
		return new RelayFrameCodec.Frame(RelayFrameCodec.Type.DATA,
				id, sequence, new byte[] {(byte) sequence});
	}

	private static final class RecordingSession
			implements RelaySessionDispatcher.Session {
		private final List<RelayFrameCodec.Frame> frames = new ArrayList<>();
		private IOException failure;
		private boolean failOnFrame;

		@Override
		public void handleFrame(RelayFrameCodec.Frame frame)
				throws IOException {
			if (failOnFrame) throw new IOException("session failure");
			frames.add(frame);
		}

		@Override
		public void fail(IOException exception) {
			failure = exception;
		}
	}

	@Test
	public void routesInterleavedFramesToTheirOwnSessions() throws Exception {
		RelaySessionDispatcher dispatcher = new RelaySessionDispatcher(4,
				sessionId -> new RecordingSession());
		RecordingSession first = new RecordingSession();
		RecordingSession second = new RecordingSession();
		byte[] firstId = id(1);
		byte[] secondId = id(2);
		dispatcher.register(firstId, first);
		dispatcher.register(secondId, second);

		dispatcher.dispatch(data(firstId, 0));
		dispatcher.dispatch(data(secondId, 0));
		dispatcher.dispatch(data(firstId, 1));

		assertEquals(2, first.frames.size());
		assertEquals(1, second.frames.size());
		assertEquals(2, dispatcher.getSessionCount());
	}

	@Test
	public void createsAndDispatchesInboundOpen() throws Exception {
		final RecordingSession accepted = new RecordingSession();
		RelaySessionDispatcher dispatcher = new RelaySessionDispatcher(2,
				sessionId -> accepted);
		byte[] sessionId = id(3);
		RelayFrameCodec.Frame open = new RelayFrameCodec.Frame(
				RelayFrameCodec.Type.OPEN, sessionId, 0,
				RelayFrameCodec.encodeWindow(4096));

		dispatcher.dispatch(open);

		assertEquals(1, dispatcher.getSessionCount());
		assertEquals(1, accepted.frames.size());
		assertSame(open, accepted.frames.get(0));
	}

	@Test
	public void sessionFailureDoesNotCloseOtherSessions() throws Exception {
		RelaySessionDispatcher dispatcher = new RelaySessionDispatcher(4,
				sessionId -> new RecordingSession());
		RecordingSession failing = new RecordingSession();
		RecordingSession healthy = new RecordingSession();
		failing.failOnFrame = true;
		byte[] failingId = id(4);
		byte[] healthyId = id(5);
		dispatcher.register(failingId, failing);
		dispatcher.register(healthyId, healthy);

		dispatcher.dispatch(data(failingId, 0));
		dispatcher.dispatch(data(healthyId, 0));

		assertNotNull(failing.failure);
		assertEquals("session failure", failing.failure.getMessage());
		assertEquals(1, healthy.frames.size());
		assertEquals(1, dispatcher.getSessionCount());
		assertFalse(dispatcher.isClosed());
	}

	@Test
	public void ignoresFramesForUnknownNonOpenSessions() throws Exception {
		RelaySessionDispatcher dispatcher = new RelaySessionDispatcher(2,
				sessionId -> new RecordingSession());
		dispatcher.dispatch(data(id(6), 0));
		assertEquals(0, dispatcher.getSessionCount());
	}

	@Test
	public void closeFailsAllSessionsAndIsIdempotent() throws Exception {
		RelaySessionDispatcher dispatcher = new RelaySessionDispatcher(2,
				sessionId -> new RecordingSession());
		RecordingSession first = new RecordingSession();
		RecordingSession second = new RecordingSession();
		dispatcher.register(id(7), first);
		dispatcher.register(id(8), second);
		IOException failure = new IOException("TLS failed");

		dispatcher.close(failure);
		dispatcher.close();

		assertSame(failure, first.failure);
		assertSame(failure, second.failure);
		assertEquals(0, dispatcher.getSessionCount());
		assertTrue(dispatcher.isClosed());
		try {
			dispatcher.register(id(9), new RecordingSession());
			fail();
		} catch (IOException expected) {
			assertTrue(expected.getMessage().contains("closed"));
		}
	}

	@Test
	public void enforcesMaximumSessionCount() throws Exception {
		RelaySessionDispatcher dispatcher = new RelaySessionDispatcher(1,
				sessionId -> new RecordingSession());
		dispatcher.register(id(10), new RecordingSession());
		try {
			dispatcher.register(id(11), new RecordingSession());
			fail();
		} catch (IOException expected) {
			assertEquals("Relay session limit reached", expected.getMessage());
		}
	}

	@Test
	public void rejectsInboundOpenWhenSessionLimitIsReached()
			throws Exception {
		final List<RelayFrameCodec.ResetCode> rejected = new ArrayList<>();
		RelaySessionDispatcher.IncomingSessionFactory factory =
				new RelaySessionDispatcher.IncomingSessionFactory() {
					@Override
					public RelaySessionDispatcher.Session create(byte[] id) {
						return new RecordingSession();
					}

					@Override
					public void reject(byte[] id,
							RelayFrameCodec.ResetCode code) {
						rejected.add(code);
					}
				};
		RelaySessionDispatcher dispatcher =
				new RelaySessionDispatcher(1, factory);
		dispatcher.register(id(13), new RecordingSession());
		dispatcher.dispatch(new RelayFrameCodec.Frame(
				RelayFrameCodec.Type.OPEN, id(14), 0,
				RelayFrameCodec.encodeWindow(1024)));

		assertEquals(1, dispatcher.getSessionCount());
		assertEquals(1, rejected.size());
		assertEquals(RelayFrameCodec.ResetCode.RESOURCE_LIMIT,
				rejected.get(0));
		assertFalse(dispatcher.isClosed());
	}

	@Test
	public void ignoresInboundOpenWithNonzeroInitialSequence()
			throws Exception {
		final int[] created = {0};
		RelaySessionDispatcher dispatcher = new RelaySessionDispatcher(2,
				sessionId -> {
					created[0]++;
					return new RecordingSession();
				});
		dispatcher.dispatch(new RelayFrameCodec.Frame(
				RelayFrameCodec.Type.OPEN, id(15), 1,
				RelayFrameCodec.encodeWindow(1024)));
		assertEquals(0, created[0]);
		assertEquals(0, dispatcher.getSessionCount());
	}

	@Test
	public void rejectsDuplicateSessionIds() throws Exception {
		RelaySessionDispatcher dispatcher = new RelaySessionDispatcher(2,
				sessionId -> new RecordingSession());
		dispatcher.register(id(12), new RecordingSession());
		try {
			dispatcher.register(id(12), new RecordingSession());
			fail();
		} catch (IOException expected) {
			assertEquals("Duplicate relay session ID", expected.getMessage());
		}
	}
}
