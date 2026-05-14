import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

public class Main {

    public static void main(String[] args) throws InterruptedException {

        AtomicInteger processed = new AtomicInteger();
        AtomicInteger dropped = new AtomicInteger();

        Flux<Long> flux = Flux.interval(Duration.ofMillis(1))
                .onBackpressureDrop(i -> dropped.incrementAndGet());

        flux
                .publishOn(Schedulers.boundedElastic())
                .subscribe(i -> {
                    try {
                        Thread.sleep(50);
                        System.out.println("Processed: " + processed.incrementAndGet());
                    } catch (InterruptedException e) {
                        e.printStackTrace();
                    }
                });

        Thread.sleep(5000);

        System.out.println("\n=====================");
        System.out.println("FINAL RESULT");
        System.out.println("=====================");
        System.out.println("Processed: " + processed.get());
        System.out.println("Dropped: " + dropped.get());
    }
}