package bftsmart.demo.map;

import java.io.IOException;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import bftsmart.communication.client.ReplyListener;
import bftsmart.tom.AsynchServiceProxy;
import bftsmart.tom.RequestContext;
import bftsmart.tom.ServiceProxy;
import bftsmart.tom.core.messages.TOMMessage;
import bftsmart.tom.core.messages.TOMMessageType;

public class BenchClient {

    public static void main(String[] args) throws Exception {
        int vus = 0;
        int stepSec = 30;
        int baseClientId = 4001;
        int prepopulate = 1000;
        int proxyCount = 4;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "-vus":             vus           = Integer.parseInt(args[++i]); break;
                case "-step-duration":   stepSec       = Integer.parseInt(args[++i]); break;
                case "-base-client-id":  baseClientId  = Integer.parseInt(args[++i]); break;
                case "-prepopulate":     prepopulate   = Integer.parseInt(args[++i]); break;
                case "-proxies":         proxyCount    = Integer.parseInt(args[++i]); break;
                default:
                    System.err.println("unknown flag: " + args[i]);
                    System.exit(2);
            }
        }
        if (vus <= 0) {
            System.err.println("usage: BenchClient -vus N [-step-duration S] [-base-client-id ID] [-prepopulate K] [-proxies P]");
            System.exit(2);
        }

        if (prepopulate > 0) {
            ServiceProxy seed = new ServiceProxy(baseClientId - 1);
            try {
                for (int k = 0; k < prepopulate; k++) {
                    MapMessage<String, String> req = new MapMessage<>();
                    req.setType(MapRequestType.PUT);
                    req.setKey(keyFor(k));
                    req.setValue("v" + k);
                    seed.invokeOrdered(MapMessage.toBytes(req));
                }
            } catch (IOException e) {
                System.err.println("prepopulate warning: " + e.getMessage());
            } finally {
                seed.close();
            }
        }

        final int VUS = vus;
        final int KEYS = Math.max(1, prepopulate);
        final long stepNanos = stepSec * 1_000_000_000L;
        final long deadline = System.nanoTime() + stepNanos;

        AsynchServiceProxy[] proxies = new AsynchServiceProxy[proxyCount];
        for (int p = 0; p < proxyCount; p++) {
            proxies[p] = new AsynchServiceProxy(baseClientId + p);
        }
        final int F = proxies[0].getViewManager().getCurrentViewF();
        final int MATCH_QUORUM = F + 1;

        System.err.printf("vus=%d proxies=%d match_quorum=%d%n", VUS, proxyCount, MATCH_QUORUM);

        Semaphore inflight = new Semaphore(VUS);
        AtomicLong totalReqs = new AtomicLong();
        AtomicLong totalErrs = new AtomicLong();
        AtomicLong totalCancelled = new AtomicLong();
        final int MAX_SAMPLES = 1_000_000;
        AtomicInteger sampleCount = new AtomicInteger();
        ConcurrentLinkedQueue<Long> latNanos = new ConcurrentLinkedQueue<>();
        AtomicInteger proxyRr = new AtomicInteger();

        long startWall = System.nanoTime();

        Thread submitter = new Thread(() -> {
            Random rng = new Random(0xDEADBEEFCAFEBABEL);
            while (System.nanoTime() < deadline) {
                try {
                    if (!inflight.tryAcquire(50, java.util.concurrent.TimeUnit.MILLISECONDS)) continue;
                } catch (InterruptedException ie) { return; }

                AsynchServiceProxy proxy = proxies[(proxyRr.getAndIncrement() & 0x7fffffff) % proxies.length];
                MapMessage<String, String> req = new MapMessage<>();
                req.setType(MapRequestType.GET);
                req.setKey(keyFor(rng.nextInt(KEYS)));
                byte[] payload;
                try {
                    payload = MapMessage.toBytes(req);
                } catch (IOException e) {
                    totalErrs.incrementAndGet();
                    inflight.release();
                    continue;
                }

                final long t0 = System.nanoTime();
                final int[] opIdHolder = new int[]{-1};
                ReplyListener listener = new ReplyListener() {
                    int matched = 0;
                    byte[] firstContent = null;
                    boolean done = false;

                    @Override public synchronized void reset() { matched = 0; firstContent = null; }

                    @Override public synchronized void replyReceived(RequestContext ctx, TOMMessage reply) {
                        if (done) return;
                        byte[] c = reply.getContent();
                        if (firstContent == null) firstContent = c;
                        if (Arrays.equals(firstContent, c)) matched++;
                        if (matched >= MATCH_QUORUM) {
                            done = true;
                            long dt = System.nanoTime() - t0;
                            totalReqs.incrementAndGet();
                            if (sampleCount.getAndIncrement() < MAX_SAMPLES) {
                                latNanos.add(dt);
                            }
                            inflight.release();
                            try { proxy.cleanAsynchRequest(opIdHolder[0]); } catch (Throwable ignored) {}
                        }
                    }
                };
                try {
                    opIdHolder[0] = proxy.invokeAsynchRequest(payload, listener, TOMMessageType.ORDERED_REQUEST);
                } catch (Throwable t) {
                    totalErrs.incrementAndGet();
                    inflight.release();
                }
            }
        }, "submitter");
        submitter.setDaemon(true);
        submitter.start();

        long graceMs = 5_000;
        long joinDeadline = deadline + graceMs * 1_000_000L;
        long remainingMs = (joinDeadline - System.nanoTime()) / 1_000_000L;
        if (remainingMs > 0) submitter.join(remainingMs);
        if (submitter.isAlive()) submitter.interrupt();

        int leftover = VUS - inflight.availablePermits();
        if (leftover > 0) totalCancelled.addAndGet(leftover);

        double elapsedSec = (System.nanoTime() - startWall) / 1e9;

        // Drain latency samples.
        long[] all = new long[Math.min(sampleCount.get(), MAX_SAMPLES)];
        int idx = 0;
        Long v;
        while ((v = latNanos.poll()) != null && idx < all.length) all[idx++] = v;
        if (idx < all.length) all = Arrays.copyOf(all, idx);
        Arrays.sort(all);

        double avg = 0, min = 0, p50 = 0, p99 = 0, max = 0;
        if (all.length > 0) {
            long sum = 0;
            for (long x : all) sum += x;
            avg = (sum / (double) all.length) / 1e6;
            min = all[0] / 1e6;
            p50 = all[(int) Math.min(all.length - 1, all.length * 0.50)] / 1e6;
            p99 = all[(int) Math.min(all.length - 1, all.length * 0.99)] / 1e6;
            max = all[all.length - 1] / 1e6;
        }
        double tps = totalReqs.get() / Math.max(elapsedSec, 1e-9);

        System.out.printf("%d,%d,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%d%n",
                VUS, totalReqs.get(), tps, avg, min, p50, p99, max, totalCancelled.get());
        if (totalErrs.get() > 0) {
            System.out.printf("errors: %d%n", totalErrs.get());
        }

        for (AsynchServiceProxy p : proxies) p.close();
        System.exit(0);
    }

    private static String keyFor(int i) {
        return String.format("k-%030d", i);
    }
}
