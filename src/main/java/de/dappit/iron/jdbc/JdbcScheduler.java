// SPDX-License-Identifier: Apache-2.0
// Copyright (c) Dapp-IT Solutions GmbH in der Gründung

package de.dappit.iron.jdbc;

import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.Exceptions;
import reactor.core.publisher.Mono;
import reactor.core.publisher.MonoSink;
import reactor.core.publisher.Operators;
import reactor.core.publisher.SynchronousSink;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.util.context.Context;

/**
 * The ONE place a blocking JDBC call may run (JDBC blocks, so every call runs on threads made for it): a fixed pool of
 * named daemon platform threads, and a limit on the calls that wait for one of them. The reactive path hands it work through
 * {@link #call} and never waits for it; an event-loop thread never touches a connection (each service's no-blocking
 * invariant test).
 *
 * <p>While every thread is busy, at most {@code maxWaiting} calls wait. The next one is refused at once with a
 * {@link JdbcWaitingLimitException} and never runs, so a database that hangs cannot pile up work without end. A thread is
 * busy until the subscriber's code has returned from the result it delivers, so a call that is subscribed there finds that
 * thread busy too. Two things are never refused: {@link #callAside}, for work that must get through while everything else
 * waits, and what a program puts on {@link #scheduler()} itself, which makes its threads busy like a call does.
 *
 * <p>The work closes what it opens. It never returns a connection or anything else that has to be closed: a result whose
 * subscriber has gone reaches nobody. An {@link AutoCloseable} that is returned all the same and that nobody takes is closed on
 * a JDBC thread, so work does not return one that others share either. That is a net with a hole: a subscriber that cancels
 * while the result is on its way to it may drop it, and this class does not see that.
 */
public final class JdbcScheduler implements AutoCloseable {

    /** How long a thread of {@link #callAside} stays without work before it ends. */
    private static final long ASIDE_IDLE_SECONDS = 10;

    private final String threadPrefix;
    private final int threads;
    private final int maxWaiting;
    private final String setting;
    private final ScheduledThreadPoolExecutor executor;
    private final Scheduler scheduler;
    private final Scheduler shared = new SharedScheduler();
    private final ScheduledThreadPoolExecutor asideExecutor;
    private final Scheduler aside;

    private final Object counts = new Object();
    /** The calls of {@link #call} that wait for a thread, and those that are on one (both under {@link #counts}). */
    private int waiting;
    private int running;
    /** The tasks of {@link #scheduler()} that are on a thread, or that were handed over to run at once (under {@link #counts}). */
    private int besides;
    /** The calls of {@link #call} and {@link #callAside} that wait for a thread: closing fails them. */
    private final Set<Call<?>> waitingCalls = ConcurrentHashMap.newKeySet();

    /**
     * @param threadPrefix the name prefix of the pool's threads (a service keeps its own so its thread names, logs and
     *                     dumps do not change), e.g. {@code "wq-sql-jdbc-"}; the Reactor scheduler is named after it
     *                     without the trailing dashes
     * @param threads      the pool's fixed size, at least one
     * @param maxWaiting   how many calls may wait while every thread is busy, 0 or more; there is no default, because only
     *                     the program knows how much it asks for at once
     * @param setting      the name of the setting that holds {@code maxWaiting}, e.g. {@code "orders.jdbc.max-waiting"}:
     *                     a refusal names it, so that an operator knows what to change
     */
    public JdbcScheduler(String threadPrefix, int threads, int maxWaiting, String setting) {
        if (threadPrefix == null || threadPrefix.isBlank()) {
            throw new IllegalArgumentException("a JDBC thread prefix");
        }
        if (threads < 1) {
            throw new IllegalArgumentException("at least one JDBC thread");
        }
        if (setting == null || setting.isBlank()) {
            throw new IllegalArgumentException("the name of the setting that limits the waiting JDBC calls");
        }
        if (maxWaiting < 0) {
            throw new IllegalArgumentException(setting + " " + maxWaiting + " is under 0: it is how many JDBC calls may wait");
        }
        this.threadPrefix = threadPrefix;
        this.threads = threads;
        this.maxWaiting = maxWaiting;
        this.setting = setting;
        // a ScheduledExecutorService (a fixed pool of `threads`): Reactor runs a delayed or periodic task only on one
        this.executor = new ScheduledThreadPoolExecutor(threads, Thread.ofPlatform().name(threadPrefix, 0)
                .daemon(true).factory());
        // a cancelled call leaves the queue at once: else calls that are cancelled while the threads hang pile up in it
        this.executor.setRemoveOnCancelPolicy(true);
        String name = threadPrefix.replaceAll("-+$", "");
        this.scheduler = Schedulers.fromExecutorService(executor, name);
        this.asideExecutor = new ScheduledThreadPoolExecutor(threads, Thread.ofPlatform().name(threadPrefix + "aside-", 0)
                .daemon(true).factory());
        this.asideExecutor.setRemoveOnCancelPolicy(true);
        this.asideExecutor.setKeepAliveTime(ASIDE_IDLE_SECONDS, TimeUnit.SECONDS);
        this.asideExecutor.allowCoreThreadTimeOut(true);
        this.aside = Schedulers.fromExecutorService(asideExecutor, name + "-aside");
    }

    /**
     * {@code work} on a JDBC thread, as a Mono (subscribed lazily; its result or failure is the Mono's). When every thread is
     * busy and the limit of waiting calls is reached, the Mono fails at once with a {@link JdbcWaitingLimitException} and
     * {@code work} never runs. A call that is cancelled while it waits never runs either, and gives its place back. A call that
     * still waits when this scheduler is closed fails with a {@link RejectedExecutionException}. An error that Reactor throws
     * instead of passing it on (a {@link LinkageError}, a {@link VirtualMachineError}) arrives as the cause of a
     * {@link RuntimeException}.
     */
    public <T> Mono<T> call(Callable<T> work) {
        return on(scheduler, true, work);
    }

    /**
     * {@code work} beside the limit: never refused, and never behind the calls that wait. It runs on threads of its own, at
     * most as many as the pool has, which exist only while they are needed. Only for work that its caller bounds itself and that
     * must get through while every other thread hangs: the cancel of a running statement (at most one for each), or a
     * periodic task that never overlaps itself. A cancel, a close and an error do to it what they do to {@link #call}.
     */
    public <T> Mono<T> callAside(Callable<T> work) {
        return on(aside, false, work);
    }

    private <T> Mono<T> on(Scheduler threads, boolean counted, Callable<T> work) {
        return Mono.defer(() -> {
            Call<T> call = new Call<>(threads, new Place(counted), work);
            return Mono.create(call).doOnError(call::taken).handle(call::take);
        });
    }

    /** One subscription of {@link #call} or {@link #callAside}. */
    final class Call<T> implements Consumer<MonoSink<T>>, Runnable {

        private final Scheduler threads;
        private final Place place;
        private final Callable<T> work;
        private final Disposable.Swap task = Disposables.swap();
        /** What the work came to, until the subscriber takes it. */
        private final AtomicReference<Outcome<T>> untaken = new AtomicReference<>();
        private volatile boolean cancelled;
        private MonoSink<T> sink;

        Call(Scheduler threads, Place place, Callable<T> work) {
            this.threads = threads;
            this.place = place;
            this.work = work;
        }

        @Override
        public void accept(MonoSink<T> subscriber) {
            sink = subscriber;
            if (!place.take()) {
                sink.error(new JdbcWaitingLimitException(maxWaiting, setting));
                return;
            }
            waitingCalls.add(this);
            sink.onCancel(this::cancel);
            try {
                task.update(threads.schedule(this));
            } catch (RejectedExecutionException | OutOfMemoryError noThread) {   // closed, or the JVM gets no more threads
                refuse(noThread);
            }
        }

        @Override
        public void run() {
            if (!place.start()) {
                return;   // cancelled while it waited, or refused by the close
            }
            waitingCalls.remove(this);
            try {
                Outcome<T> outcome = outcome();
                untaken.set(outcome);
                if (outcome.failure() == null) {
                    sink.success(outcome.value());
                } else {
                    sink.error(outcome.failure());
                }
                if (cancelled) {
                    drop(untaken.getAndSet(null));
                }
            } finally {
                place.end();   // not before the subscriber's code has returned: until then the thread is busy
            }
        }

        private Outcome<T> outcome() {
            try {
                return new Outcome<>(work.call(), null);
            } catch (Throwable failure) {
                return new Outcome<>(null, passedOn(failure));
            }
        }

        private void cancel() {
            cancelled = true;
            if (place.leave()) {
                waitingCalls.remove(this);
            }
            task.dispose();
            Outcome<T> left = untaken.getAndSet(null);
            if (left != null) {   // it was there, and the subscriber had not asked for it
                closeAside(() -> drop(left));
            }
        }

        /** Fails a call that waits; one that runs or is over is left alone. */
        void refuse(Throwable why) {
            if (place.leave()) {
                waitingCalls.remove(this);
                sink.error(passedOn(why));
            }
        }

        void take(T value, SynchronousSink<T> subscriber) {
            if (untaken.getAndSet(null) != null) {   // else the cancel came first, and it is closed
                subscriber.next(value);
            }
        }

        void taken(Throwable failure) {
            untaken.set(null);
        }

        private void drop(Outcome<T> outcome) {
            if (outcome == null) {
                return;
            }
            if (outcome.failure() != null) {
                Operators.onErrorDropped(outcome.failure(), Context.of(sink.contextView()));
            } else if (outcome.value() instanceof AutoCloseable open) {
                try {
                    open.close();
                } catch (Exception failure) {
                    Operators.onErrorDropped(failure, Context.of(sink.contextView()));
                }
            }
        }
    }

    private record Outcome<T>(T value, Throwable failure) {
    }

    /** Reactor throws some errors on the thread that meets them, and the subscriber then waits for ever: those are wrapped. */
    private static Throwable passedOn(Throwable failure) {
        return Exceptions.isFatal(failure)
                ? new IllegalStateException("a JDBC call failed with " + failure.getClass().getName(), failure) : failure;
    }

    /** A close can block, and the thread that cancels may be an event loop. */
    private void closeAside(Runnable close) {
        try {
            aside.schedule(close);
        } catch (RejectedExecutionException closed) {
            Thread.ofPlatform().name(threadPrefix + "close").daemon(true).start(close);
        }
    }

    /** How many calls of {@link #call} wait for a thread right now. */
    public int waiting() {
        synchronized (counts) {
            return waiting;
        }
    }

    /** How many tasks the pool's queue holds (for the tests: a cancelled call must not stay in it). */
    int queued() {
        return executor.getQueue().size();
    }

    /** How many tasks the queue of {@link #callAside} holds (for the tests). */
    int queuedAside() {
        return asideExecutor.getQueue().size();
    }

    /** How many threads {@link #callAside} has right now (for the tests). */
    int threadsAside() {
        return asideExecutor.getPoolSize();
    }

    /** How many calls of {@link #call} are on a thread right now (for the tests). */
    int running() {
        synchronized (counts) {
            return running;
        }
    }

    /** How many tasks of {@link #scheduler()} make a thread busy right now (for the tests). */
    int besides() {
        synchronized (counts) {
            return besides;
        }
    }

    /**
     * One call's place: taken when it is handed over, given back exactly once, by whichever comes first of its start and its end
     * without a start (a cancel, or a scheduler that is closed). A thread that is still free counts as a place too, so a burst
     * is not refused only because the threads have not picked their work up yet.
     */
    final class Place {

        /** Whether the limit holds for it; the place of a call aside only knows whether it still waits. */
        private final boolean counted;
        private boolean waits;

        Place() {
            this(true);
        }

        Place(boolean counted) {
            this.counted = counted;
        }

        boolean take() {
            synchronized (counts) {
                if (counted) {
                    if (waiting >= (long) maxWaiting + Math.max(0, threads - running - besides)) {
                        return false;
                    }
                    waiting++;
                }
                waits = true;
                return true;
            }
        }

        boolean start() {
            synchronized (counts) {
                if (!leave()) {
                    return false;
                }
                if (counted) {
                    running++;
                }
                return true;
            }
        }

        void end() {
            synchronized (counts) {
                if (counted) {
                    running--;
                }
            }
        }

        /** Whether it still waited. */
        boolean leave() {
            synchronized (counts) {
                if (!waits) {
                    return false;
                }
                waits = false;
                if (counted) {
                    waiting--;
                }
                return true;
            }
        }
    }

    /** {@link #scheduler()}: the pool's threads, each busy for the limit while a task of it runs. */
    private final class SharedScheduler implements Scheduler {

        @Override
        public Disposable schedule(Runnable work) {
            return atOnce(work, null);
        }

        @Override
        public Disposable schedule(Runnable work, long delay, TimeUnit unit) {
            return later(work, null, delay, unit);
        }

        @Override
        public Disposable schedulePeriodically(Runnable work, long initialDelay, long period, TimeUnit unit) {
            return periodically(work, null, initialDelay, period, unit);
        }

        @Override
        public Worker createWorker() {
            return new SharedWorker();
        }

        @Override
        public long now(TimeUnit unit) {
            return scheduler.now(unit);
        }

        @Override
        public boolean isDisposed() {
            return scheduler.isDisposed();
        }

        @Override
        public void dispose() {
            close();
        }

        @Override
        public String toString() {
            return scheduler.toString();
        }
    }

    private final class SharedWorker implements Scheduler.Worker {

        private final Disposable.Composite tasks = Disposables.composite();

        @Override
        public Disposable schedule(Runnable work) {
            return atOnce(work, tasks);
        }

        @Override
        public Disposable schedule(Runnable work, long delay, TimeUnit unit) {
            return later(work, tasks, delay, unit);
        }

        @Override
        public Disposable schedulePeriodically(Runnable work, long initialDelay, long period, TimeUnit unit) {
            return periodically(work, tasks, initialDelay, period, unit);
        }

        @Override
        public void dispose() {
            tasks.dispose();
        }

        @Override
        public boolean isDisposed() {
            return tasks.isDisposed();
        }
    }

    private Disposable atOnce(Runnable work, Disposable.Composite owner) {
        return new Task(work, owner, true, false).handOver(scheduler::schedule);
    }

    private Disposable later(Runnable work, Disposable.Composite owner, long delay, TimeUnit unit) {
        return new Task(work, owner, delay <= 0, false).handOver(task -> scheduler.schedule(task, delay, unit));
    }

    private Disposable periodically(Runnable work, Disposable.Composite owner, long initialDelay, long period, TimeUnit unit) {
        return new Task(work, owner, false, true)
                .handOver(task -> scheduler.schedulePeriodically(task, initialDelay, period, unit));
    }

    /** One task of {@link #scheduler()}. It is counted while it is on a thread; one that may run at once, from its hand-over. */
    private final class Task implements Runnable, Disposable {

        private final Runnable work;
        /** The worker's tasks, or null. */
        private final Disposable.Composite owner;
        private final boolean atOnce;
        private final boolean repeats;
        private final Disposable.Swap handle = Disposables.swap();
        // under counts
        private boolean counted;
        private boolean runs;
        private boolean over;

        Task(Runnable work, Disposable.Composite owner, boolean atOnce, boolean repeats) {
            this.work = work;
            this.owner = owner;
            this.atOnce = atOnce;
            this.repeats = repeats;
        }

        Disposable handOver(Function<Runnable, Disposable> threads) {
            if (owner != null && !owner.add(this)) {
                throw Exceptions.failWithRejected();   // the worker is disposed
            }
            if (atOnce) {
                count();
            }
            try {
                handle.update(threads.apply(this));
            } catch (RejectedExecutionException | OutOfMemoryError noThread) {
                dispose();
                throw noThread;
            }
            return this;
        }

        private void count() {
            synchronized (counts) {
                if (!counted && !over) {
                    counted = true;
                    besides++;
                }
            }
        }

        private void uncount() {
            synchronized (counts) {
                if (counted) {
                    counted = false;
                    besides--;
                }
            }
        }

        @Override
        public void run() {
            synchronized (counts) {
                if (over) {
                    return;
                }
                count();
                runs = true;
            }
            try {
                work.run();
            } finally {
                synchronized (counts) {
                    runs = false;
                    uncount();
                    over |= !repeats;
                }
                if (!repeats && owner != null) {
                    owner.remove(this);
                }
            }
        }

        @Override
        public void dispose() {
            synchronized (counts) {
                over = true;
                if (!runs) {
                    uncount();
                }
            }
            handle.dispose();
            if (owner != null) {
                owner.remove(this);
            }
        }

        @Override
        public boolean isDisposed() {
            synchronized (counts) {
                return over;
            }
        }
    }

    /**
     * The run-time half of the rule: a JDBC call on a non-blocking thread (a reactor-netty event loop, Reactor's
     * parallel scheduler) is refused before it can block one. Every lend calls it. It knows only the threads that Reactor marks
     * as non-blocking: the event loop of another library, or a virtual thread, passes.
     */
    public static void requireBlockingThread() {
        if (Schedulers.isInNonBlockingThread()) {
            throw new IllegalStateException("JDBC on a non-blocking thread (" + Thread.currentThread().getName()
                    + "): run it through JdbcScheduler.call");
        }
    }

    /** The prefix this pool's threads are named with. */
    public String threadPrefix() {
        return threadPrefix;
    }

    /**
     * The scheduler itself, on the pool's threads (a service's periodic ticks run on it). What is put on it is never refused and
     * is not among the calls that {@link #waiting()} counts, but a thread it runs on is busy for the limit. To dispose it is to
     * {@link #close} this.
     */
    public Scheduler scheduler() {
        return shared;
    }

    /**
     * Ends the threads. A call that runs is interrupted; one that still waits never runs and fails with a
     * {@link RejectedExecutionException}, on the thread that closes, and so does every later call. What a program put on
     * {@link #scheduler()} itself and has not started is dropped.
     */
    @Override
    public void close() {
        scheduler.dispose();
        executor.shutdown();
        aside.dispose();
        asideExecutor.shutdown();
        for (Call<?> call : waitingCalls) {
            try {
                call.refuse(new RejectedExecutionException("the JDBC threads " + threadPrefix + " are closed, and this call "
                        + "was still waiting for one"));
            } catch (RuntimeException subscriber) {   // one subscriber's code must not keep the signal from the next one
                Operators.onErrorDropped(subscriber, Context.empty());
            }
        }
    }
}
