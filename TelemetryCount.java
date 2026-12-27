
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class TelemetryCount {
    static int unsafeCount;   // shared and NOT thread-safe
    static final AtomicInteger safeCount = new AtomicInteger();
    static final Map<String, Integer> perCooler = new ConcurrentHashMap<>();

    public static void main(String[] args) throws Exception {
        String folder = args.length > 0 ? args[0] : "data/2026-11-21";

        System.out.println("--- One thread ---");
        int total = 0;
        for (int i = 1; i <= 6; i++) {
            try (var reader = Files.newBufferedReader(file(folder, i))) {
                reader.readLine();   // skip header
                String line;
                while ((line = reader.readLine()) != null) {
                    if (!line.isBlank()) total++;
                }
            }
        }
        System.out.println("Total = " + total);

        System.out.println("--- Six threads, normal int ---");
        for (int run = 1; run <= 10; run++) {
            unsafeCount = 0;
            runSixThreads(folder, false);
            System.out.println("Run " + run + ": " + unsafeCount);
        }

        System.out.println("--- Six threads, AtomicInteger ---");
        for (int run = 1; run <= 10; run++) {
            safeCount.set(0);
            perCooler.clear();
            runSixThreads(folder, true);
            System.out.println("Run " + run + ": " + safeCount.get());
        }
        System.out.println("Per cooler: " + new TreeMap<>(perCooler));
    }

    static Path file(String folder, int i) {
        return Path.of(folder, "gw-" + i + ".csv");
    }

    static void runSixThreads(String folder, boolean safe) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(6);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> tasks = new ArrayList<>();
        for (int i = 1; i <= 6; i++) {
            Path path = file(folder, i);
            tasks.add(pool.submit(() -> {
                start.await();   // all threads start together
                try (var reader = Files.newBufferedReader(path)) {
                    reader.readLine();   // skip header
                    String line;
                    while ((line = reader.readLine()) != null) {
                        if (line.isBlank()) continue;
                        if (safe) {
                            safeCount.incrementAndGet();
                            perCooler.merge(line.split(",")[0], 1, Integer::sum);
                        } else {
                            unsafeCount++;
                        }
                    }
                }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> t : tasks) t.get();   // wait for every task
        pool.shutdown();
    }
}
