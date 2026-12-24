// SPDX-License-Identifier: Apache-2.0
// Copyright (c) Dapp-IT Solutions GmbH in der Gründung

package de.dappit.iron.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;
import reactor.core.Disposable;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Hooks;
import reactor.core.publisher.Mono;
import reactor.core.publisher.MonoSink;
import reactor.core.publisher.SynchronousSink;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/** The JDBC scheduler: named threads, a fixed number of them, a limit on what waits, the non-blocking-thread guard. */
class JdbcSchedulerTest {

    private static final String SETTING = "test.jdbc.max-waiting";

    @Test
    void workRunsOnTheCallersPrefixedDaemonThreadsAndNeverMoreThanTheBound() {
        Set<String> names = ConcurrentHashMap.newKeySet();
        try (JdbcScheduler jdbc = new JdbcScheduler("wq-sql-jdbc-", 2, 40, SETTING)) {
            Flux.range(0, 40).flatMap(i -> jdbc.call(() -> {
                JdbcScheduler.requireBlockingThread();
                assertTrue(Thread.currentThread().isDaemon());
                names.add(Thread.currentThread().getName());
                return i;
            })).blockLast(Duration.ofSeconds(10));
            assertEquals("wq-sql-jdbc-", jdbc.threadPrefix());
        }
        assertTrue(!names.isEmpty() && names.size() <= 2, "at most the 2 threads of the bound: " + names);
        assertTrue(names.stream().allMatch(n -> n.startsWith("wq-sql-jdbc-")), names.toString());
    }

    @Test
    void anotherServicesPrefixNamesItsThreads() {
        try (JdbcScheduler jdbc = new JdbcScheduler("other-jdbc-", 1, 40, SETTING)) {
            assertTrue(jdbc.call(() -> Thread.currentThread().getName()).block(Duration.ofSeconds(5))
                    .startsWith("other-jdbc-"));
        }
    }

    @Test
    void aFailureIsTheMonosFailure() {
        try (JdbcScheduler jdbc = new JdbcScheduler("t-jdbc-", 1, 40, SETTING)) {
            assertThrows(IllegalStateException.class, () -> jdbc.<String>call(() -> {
                throw new IllegalStateException("boom");
            }).block(Duration.ofSeconds(5)));
        }
    }

    @Test
    void aNonBlockingThreadIsRefusedBeforeItCanBlock() {
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> Mono.fromRunnable(
                JdbcScheduler::requireBlockingThread).subscribeOn(Schedulers.parallel()).block(Duration.ofSeconds(5)));
        assertTrue(e.getMessage().contains("non-blocking"), e.getMessage());
        JdbcScheduler.requireBlockingThread();
    }

    @Test
    void aBlankPrefixNoThreadAMissingSettingOrANegativeLimitIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> new JdbcScheduler(" ", 1, 1, SETTING));
        assertThrows(IllegalArgumentException.class, () -> new JdbcScheduler(null, 1, 1, SETTING));
        assertThrows(IllegalArgumentException.class, () -> new JdbcScheduler("t-", 0, 1, SETTING));
        assertThrows(IllegalArgumentException.class, () -> new JdbcScheduler("t-", 1, 1, null));
        assertThrows(IllegalArgumentException.class, () -> new JdbcScheduler("t-", 1, 1, " "));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> new JdbcScheduler("t-", 1, -1, SETTING))
                .getMessage().startsWith(SETTING + " -1 "), "an operator reads which setting is wrong");
    }

    @Test
    void beyondTheLimitACallIsRefusedAtOnceByNameAndNeverRuns() throws Exception {
        try (JdbcScheduler jdbc = new JdbcScheduler("t-", 2, 3, SETTING); Hanging hanging = new Hanging(jdbc, 2)) {
            AtomicInteger ran = new AtomicInteger();
            List<CompletableFuture<Integer>> waiting = IntStream.range(0, 3)
                    .mapToObj(i -> jdbc.call(ran::incrementAndGet).toFuture()).toList();
            assertEquals(3, jdbc.waiting());
            AtomicInteger refusedRan = new AtomicInteger();
            for (int i = 0; i < 10_000; i++) {
                CompletableFuture<Integer> refused = jdbc.call(refusedRan::incrementAndGet).toFuture();
                assertTrue(refused.isDone(), "refused at once, while every thread hangs");
                JdbcWaitingLimitException e = assertInstanceOf(JdbcWaitingLimitException.class, refused.exceptionNow());
                assertEquals(3, e.limit());
                assertEquals(SETTING, e.setting());
                assertTrue(e.getMessage().contains("3") && e.getMessage().contains(SETTING), e.getMessage());
            }
            assertEquals(3, jdbc.queued(), "a refused call leaves nothing behind");

            hanging.release();
            for (CompletableFuture<Integer> call : waiting) {
                call.get(5, TimeUnit.SECONDS);
            }
            jdbc.call(() -> 1).block(Duration.ofSeconds(5));
            assertEquals(3, ran.get(), "what waited within the limit runs");
            assertEquals(0, refusedRan.get(), "what was refused never runs");
            assertEquals(0, jdbc.waiting());
        }
    }

    @Test
    void aBurstTheFreeThreadsCanTakeIsNotRefusedEvenWhenNothingMayWait() {
        for (int round = 0; round < 200; round++) {
            try (JdbcScheduler jdbc = new JdbcScheduler("t-", 4, 0, SETTING)) {
                CyclicBarrier together = new CyclicBarrier(4);
                assertEquals(4, Flux.range(0, 4).flatMap(i -> jdbc.call(() -> together.await(5, TimeUnit.SECONDS)))
                        .count().block(Duration.ofSeconds(10)));
            }
        }
    }

    @Test
    void theLargestLimitIsNoLimitOfZero() {
        try (JdbcScheduler jdbc = new JdbcScheduler("t-", 1, Integer.MAX_VALUE, SETTING)) {
            assertEquals(1, jdbc.call(() -> 1).block(Duration.ofSeconds(5)));
        }
    }

    @Test
    void aWaitingCallThatIsCancelledGivesItsPlaceBackLeavesTheQueueAndNeverRuns() throws Exception {
        try (JdbcScheduler jdbc = new JdbcScheduler("t-", 1, 1, SETTING); Hanging hanging = new Hanging(jdbc, 1)) {
            AtomicInteger ran = new AtomicInteger();
            for (int i = 0; i < 1_000; i++) {
                AtomicReference<Throwable> refused = new AtomicReference<>();
                Disposable call = jdbc.call(ran::incrementAndGet).subscribe(v -> { }, refused::set);
                assertNull(refused.get(), "the place of the cancelled call before it is free");
                assertEquals(1, jdbc.waiting());
                call.dispose();
                call.dispose();
                assertEquals(0, jdbc.waiting(), "given back once, however often it is cancelled");
            }
            assertEquals(0, jdbc.queued(), "a cancelled call does not stay in the queue while the thread hangs");
            hanging.release();
            jdbc.call(() -> 1).block(Duration.ofSeconds(5));
            assertEquals(0, ran.get(), "a cancelled waiting call never runs");
        }
    }

    /** The cancel can come between Reactor's own look at it and the start of the work: the place decides, and the work stays out. */
    @Test
    void aPlaceThatWasGivenBackStartsNothingAndAStartedOneIsNotGivenBackAgain() {
        try (JdbcScheduler jdbc = new JdbcScheduler("t-", 1, 1, SETTING)) {
            JdbcScheduler.Place cancelled = jdbc.new Place();
            assertTrue(cancelled.take());
            cancelled.leave();
            assertFalse(cancelled.start(), "the work of a cancelled call does not start");
            assertEquals(0, jdbc.waiting());
            assertEquals(0, jdbc.running());

            JdbcScheduler.Place started = jdbc.new Place();
            assertTrue(started.take() && started.start());
            started.leave();
            assertEquals(0, jdbc.waiting());
            assertEquals(1, jdbc.running(), "a cancelled call that runs holds its thread until it ends");
            started.end();
            assertEquals(0, jdbc.running());
        }
    }

    @Test
    void aCallThatFailsAndACallOnAClosedSchedulerGiveTheirPlaceBack() throws Exception {
        JdbcScheduler jdbc = new JdbcScheduler("t-", 1, 0, SETTING);
        for (int i = 0; i < 100; i++) {
            assertEquals("boom", assertThrows(IllegalStateException.class, () -> jdbc.call(() -> {
                throw new IllegalStateException("boom");
            }).block(Duration.ofSeconds(5))).getMessage());
            await(() -> jdbc.running() == 0);   // the thread is free once it has delivered the signal
        }
        jdbc.close();
        for (int i = 0; i < 3; i++) {
            assertThrows(RejectedExecutionException.class, () -> jdbc.call(() -> 1).block(Duration.ofSeconds(5)));
        }
        assertEquals(0, jdbc.waiting());
        assertEquals(0, jdbc.running());
    }

    /** The place is given back once although the start, the end (a result or a failure) and the cancel of a call meet. */
    @Test
    void aPlaceIsGivenBackOnceWhenStartFailureAndCancelMeet() throws Exception {
        Hooks.onErrorDropped(e -> { });   // a failure after the cancel has no reader: Reactor would log each one
        try (JdbcScheduler jdbc = new JdbcScheduler("t-", 2, 1_000, SETTING)) {
            for (int i = 0; i < 20_000; i++) {
                boolean fails = i % 2 == 0;
                Disposable call = jdbc.call(() -> {
                    if (fails) {
                        throw new IllegalStateException("boom");
                    }
                    return 1;
                }).subscribe(v -> { }, e -> { });
                for (int spin = i % 50; spin > 0; spin--) {
                    Thread.onSpinWait();
                }
                call.dispose();
                assertTrue(jdbc.waiting() >= 0, "given back twice");
            }
            await(() -> jdbc.running() == 0);
            assertEquals(0, jdbc.waiting());
        } finally {
            Hooks.resetOnErrorDropped();
        }
    }

    @Test
    void workBesideTheLimitRunsWhileEveryThreadHangsAndNoMoreMayWait() throws Exception {
        try (JdbcScheduler jdbc = new JdbcScheduler("t-", 1, 1, SETTING); Hanging hanging = new Hanging(jdbc, 1)) {
            CompletableFuture<Integer> waits = jdbc.call(() -> 1).toFuture();
            assertInstanceOf(JdbcWaitingLimitException.class, jdbc.call(() -> 1).toFuture().exceptionNow());
            String thread = jdbc.callAside(() -> {
                JdbcScheduler.requireBlockingThread();
                assertTrue(Thread.currentThread().isDaemon());
                return Thread.currentThread().getName();
            }).block(Duration.ofSeconds(5));
            assertTrue(thread.startsWith("t-aside-"), thread);
            assertFalse(waits.isDone(), "it did not wait for a thread of the pool");
            assertEquals(1, jdbc.waiting(), "and is not counted");
        }
    }

    @Test
    void aThreadThatStillRunsTheSubscribersCodeIsBusy() throws Exception {
        try (JdbcScheduler jdbc = new JdbcScheduler("t-", 2, 1, SETTING)) {
            CountDownLatch delivering = new CountDownLatch(2);
            CountDownLatch release = new CountDownLatch(1);
            for (int i = 0; i < 2; i++) {
                jdbc.call(() -> 1).subscribe(v -> {
                    delivering.countDown();
                    hold(release);
                });
            }
            assertTrue(delivering.await(5, TimeUnit.SECONDS), "both threads are in the subscribers' code");
            CompletableFuture<Integer> waits = jdbc.call(() -> 1).toFuture();
            assertInstanceOf(JdbcWaitingLimitException.class, jdbc.call(() -> 1).toFuture().exceptionNow(),
                    "one may wait, and one waits");
            assertEquals(1, jdbc.waiting());
            release.countDown();
            assertEquals(1, waits.get(5, TimeUnit.SECONDS));
            await(() -> jdbc.running() == 0);
        }
    }

    @Test
    void workOnTheSchedulerItselfMakesItsThreadsBusyFromTheMomentItIsHandedOver() throws Exception {
        for (boolean worker : new boolean[] {false, true}) {
            try (JdbcScheduler jdbc = new JdbcScheduler("t-", 2, 0, SETTING)) {
                CountDownLatch release = new CountDownLatch(1);
                Scheduler.Worker own = jdbc.scheduler().createWorker();
                for (int i = 0; i < 2; i++) {
                    Runnable holds = () -> hold(release);
                    Disposable task = worker ? own.schedule(holds) : jdbc.scheduler().schedule(holds);
                    assertFalse(task.isDisposed());
                }
                assertInstanceOf(JdbcWaitingLimitException.class, jdbc.call(() -> 1).toFuture().exceptionNow(),
                        "nothing may wait, and no thread is free");
                release.countDown();
                await(() -> jdbc.besides() == 0);
                assertEquals(1, jdbc.call(() -> 1).block(Duration.ofSeconds(5)));
                own.dispose();
            }
        }
    }

    @Test
    void workOnTheSchedulerIsCountedOnceWhetherItRunsFailsRepeatsOrIsCancelled() throws Exception {
        try (JdbcScheduler jdbc = new JdbcScheduler("t-", 2, 1_000, SETTING)) {
            Scheduler.Worker worker = jdbc.scheduler().createWorker();
            AtomicInteger ticks = new AtomicInteger();
            Disposable periodic = jdbc.scheduler().schedulePeriodically(ticks::incrementAndGet, 0, 1, TimeUnit.MILLISECONDS);
            worker.schedulePeriodically(ticks::incrementAndGet, 1, 1, TimeUnit.MILLISECONDS);
            for (int i = 0; i < 20_000; i++) {
                Disposable task = i % 2 == 0 ? jdbc.scheduler().schedule(() -> { }) : worker.schedule(() -> { });
                for (int spin = i % 50; spin > 0; spin--) {
                    Thread.onSpinWait();
                }
                task.dispose();
                task.dispose();
                assertTrue(jdbc.besides() >= 0, "given back twice");
            }
            await(() -> ticks.get() > 20);
            Disposable later = worker.schedule(() -> { }, 1, TimeUnit.HOURS);
            periodic.dispose();
            worker.dispose();
            assertTrue(later.isDisposed(), "a worker's end ends its tasks");
            assertThrows(RejectedExecutionException.class, () -> worker.schedule(() -> { }));
            await(() -> jdbc.besides() == 0);
            await(() -> jdbc.queued() == 0);
        }
    }

    @Test
    void closingFailsEveryCallThatWaitsAndGivesItsPlaceBack() throws Exception {
        JdbcScheduler jdbc = new JdbcScheduler("t-", 1, 3, SETTING);
        CountDownLatch started = new CountDownLatch(2);
        CompletableFuture<Integer> running = jdbc.call(() -> blocked(started)).toFuture();
        CompletableFuture<Integer> runningAside = jdbc.callAside(() -> blocked(started)).toFuture();
        assertTrue(started.await(5, TimeUnit.SECONDS));
        AtomicInteger ran = new AtomicInteger();
        List<CompletableFuture<Integer>> waiting = List.of(jdbc.call(ran::incrementAndGet).toFuture(),
                jdbc.call(ran::incrementAndGet).toFuture(), jdbc.callAside(ran::incrementAndGet).toFuture());
        jdbc.close();
        for (CompletableFuture<Integer> call : waiting) {
            assertInstanceOf(RejectedExecutionException.class,
                    assertThrows(ExecutionException.class, () -> call.get(5, TimeUnit.SECONDS)).getCause());
        }
        assertEquals(0, jdbc.waiting());
        for (CompletableFuture<Integer> call : List.of(running, runningAside)) {
            assertInstanceOf(InterruptedException.class,
                    assertThrows(ExecutionException.class, () -> call.get(5, TimeUnit.SECONDS)).getCause(),
                    "a running call is interrupted");
        }
        await(() -> jdbc.running() == 0);
        assertEquals(0, ran.get());
        jdbc.close();
    }

    @Test
    void anErrorReactorWouldThrowReachesTheSubscriberAsItsCause() throws Exception {
        try (JdbcScheduler jdbc = new JdbcScheduler("t-", 1, 1, SETTING)) {
            for (Error fatal : List.of(new NoClassDefFoundError("com/example/Driver"), new StackOverflowError(),
                    new ExceptionInInitializerError("x"), new OutOfMemoryError("x"))) {
                for (Mono<Integer> call : List.<Mono<Integer>>of(jdbc.call(() -> {
                    throw fatal;
                }), jdbc.callAside(() -> {
                    throw fatal;
                }))) {
                    ExecutionException e = assertThrows(ExecutionException.class,
                            () -> call.toFuture().get(5, TimeUnit.SECONDS));
                    assertInstanceOf(RuntimeException.class, e.getCause());
                    assertSame(fatal, e.getCause().getCause());
                }
            }
            await(() -> jdbc.running() == 0);
        }
    }

    @Test
    void aCancelledCallAsideLeavesTheQueueAndItsThreadsEndWhenIdle() throws Exception {
        try (JdbcScheduler jdbc = new JdbcScheduler("t-", 1, 1, SETTING)) {
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            jdbc.callAside(() -> {
                started.countDown();
                return release.await(60, TimeUnit.SECONDS);
            }).subscribe();
            assertTrue(started.await(5, TimeUnit.SECONDS));
            AtomicInteger ran = new AtomicInteger();
            for (int i = 0; i < 1_000; i++) {
                jdbc.callAside(ran::incrementAndGet).subscribe().dispose();
            }
            assertEquals(0, jdbc.queuedAside());
            release.countDown();
            assertEquals(1, jdbc.callAside(() -> 1).block(Duration.ofSeconds(5)));
            assertEquals(0, ran.get());
            assertEquals(1, jdbc.threadsAside());
            for (long end = System.nanoTime() + 20_000_000_000L; jdbc.threadsAside() > 0;) {
                assertTrue(System.nanoTime() < end, "a thread aside without work ends");
                Thread.sleep(50);
            }
        }
    }

    @Test
    void aResultNobodyTakesIsClosedOnAJdbcThreadAndATakenOneIsNot() throws Exception {
        try (JdbcScheduler jdbc = new JdbcScheduler("t-", 1, 1, SETTING)) {
            for (boolean aside : new boolean[] {false, true}) {
                CountDownLatch started = new CountDownLatch(1);
                CountDownLatch release = new CountDownLatch(1);
                Result late = new Result();
                Callable<Result> work = () -> {
                    started.countDown();
                    hold(release);
                    return late;
                };
                Disposable cancelled = (aside ? jdbc.callAside(work) : jdbc.call(work)).subscribe();
                assertTrue(started.await(5, TimeUnit.SECONDS));
                cancelled.dispose();
                release.countDown();
                assertTrue(late.closedOn.get(5, TimeUnit.SECONDS).startsWith("t-"), "cancelled while it ran");
                await(() -> jdbc.running() == 0);

                Result held = new Result();
                BaseSubscriber<Result> asksForNothing = new BaseSubscriber<>() {
                    @Override
                    protected void hookOnSubscribe(Subscription subscription) {
                        // no request: the result is there, and nobody has asked for it
                    }
                };
                (aside ? jdbc.callAside(() -> held) : jdbc.call(() -> held)).subscribe(asksForNothing);
                await(() -> jdbc.running() == 0);
                assertEquals(1, jdbc.callAside(() -> 1).block(Duration.ofSeconds(5)));
                asksForNothing.cancel();
                assertTrue(held.closedOn.get(5, TimeUnit.SECONDS).startsWith("t-"), "cancelled before it was asked for");

                Result taken = (aside ? jdbc.callAside(Result::new) : jdbc.call(Result::new)).block(Duration.ofSeconds(5));
                await(() -> jdbc.running() == 0);
                assertFalse(taken.closedOn.isDone(), "the subscriber has it, and closes it itself");
            }
        }
    }

    /**
     * Whoever wins, the result is either the subscriber's or closed, and never both. The subscriber here takes whatever reaches
     * it; one that drops a result after its own cancel (Reactor's lambda subscriber does) is out of the library's sight.
     */
    @Test
    void aResultIsTakenOrClosedWhenItsDeliveryAndTheCancelMeet() throws Exception {
        try (JdbcScheduler jdbc = new JdbcScheduler("t-", 2, 1_000, SETTING)) {
            for (int i = 0; i < 20_000; i++) {
                AtomicReference<Result> made = new AtomicReference<>();
                AtomicReference<Result> taken = new AtomicReference<>();
                Disposable call = jdbc.call(() -> {
                    Result result = new Result();
                    made.set(result);
                    return result;
                }).subscribeWith(new BaseSubscriber<>() {
                    @Override
                    protected void hookOnNext(Result result) {
                        taken.set(result);
                    }
                });
                for (int spin = i % 200; spin > 0; spin--) {
                    Thread.onSpinWait();
                }
                call.dispose();
                await(() -> jdbc.running() == 0 && jdbc.waiting() == 0);
                if (made.get() != null && taken.get() == null) {
                    made.get().closedOn.get(5, TimeUnit.SECONDS);
                } else if (made.get() != null) {
                    assertFalse(made.get().closedOn.isDone(), "taken and closed");
                }
            }
        }
    }

    /** The cancel can come when the result is already on its way: it is closed once, and the subscriber gets no closed result. */
    @Test
    @SuppressWarnings("unchecked")
    void aResultThatACancelOnItsWayClosedIsNotHandedOver() throws Exception {
        try (JdbcScheduler jdbc = new JdbcScheduler("t-", 1, 1, SETTING)) {
            Result result = new Result();
            JdbcScheduler.Call<Result> call = jdbc.new Call<>(jdbc.scheduler(), jdbc.new Place(), () -> result);
            List<Object> handedOver = new CopyOnWriteArrayList<>();
            SynchronousSink<Result> subscriber = proxy(SynchronousSink.class, (method, args) ->
                    method.equals("next") ? handedOver.add(args[0]) : null);
            AtomicReference<Disposable> cancel = new AtomicReference<>();
            call.accept(proxy(MonoSink.class, (method, args) -> {
                if (method.equals("onCancel")) {
                    cancel.set((Disposable) args[0]);
                } else if (method.equals("success")) {
                    cancel.get().dispose();
                    call.take((Result) args[0], subscriber);
                }
                return null;
            }));
            assertTrue(result.closedOn.get(5, TimeUnit.SECONDS).startsWith("t-aside-"), "on no thread of the canceller");
            await(() -> jdbc.running() == 0 && jdbc.besides() == 0);
            assertEquals(List.of(), handedOver);
        }
    }

    @SuppressWarnings("unchecked")
    private static <P> P proxy(Class<P> type, BiFunction<String, Object[], Object> answer) {
        return (P) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, args) -> {
            Object value = answer.apply(method.getName(), args);
            return method.getReturnType() == void.class ? null : value;
        });
    }

    /** Something a call opens and wrongly returns; it notes the thread that closed it. */
    private static final class Result implements AutoCloseable {

        private final CompletableFuture<String> closedOn = new CompletableFuture<>();

        @Override
        public void close() {
            assertTrue(closedOn.complete(Thread.currentThread().getName()), "closed once");
        }
    }

    private static int blocked(CountDownLatch started) throws InterruptedException {
        started.countDown();
        Thread.sleep(60_000);
        return 1;
    }

    /** Holds the thread until {@code release}, an interrupt or not. */
    private static void hold(CountDownLatch release) {
        for (boolean held = true; held;) {
            try {
                held = !release.await(60, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                // the cancel of a running call interrupts it; a statement on a silent database goes on all the same
            }
        }
    }

    private static void await(BooleanSupplier holds) throws InterruptedException {
        for (long end = System.nanoTime() + 5_000_000_000L; !holds.getAsBoolean();) {
            assertTrue(System.nanoTime() < end, "not within 5 s");
            Thread.sleep(1);
        }
    }

    /** {@code threads} calls that hold their threads, as statements on a database that hangs do. */
    private static final class Hanging implements AutoCloseable {

        private final CountDownLatch released = new CountDownLatch(1);

        Hanging(JdbcScheduler jdbc, int threads) throws InterruptedException {
            CountDownLatch started = new CountDownLatch(threads);
            for (int i = 0; i < threads; i++) {
                jdbc.call(() -> {
                    started.countDown();
                    return released.await(60, TimeUnit.SECONDS);
                }).subscribe();
            }
            assertTrue(started.await(5, TimeUnit.SECONDS), "every thread is held");
        }

        void release() {
            released.countDown();
        }

        @Override
        public void close() {
            release();
        }
    }
}
