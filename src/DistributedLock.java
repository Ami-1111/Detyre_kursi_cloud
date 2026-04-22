import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.locks.InterProcessMutex;
import org.apache.curator.retry.ExponentialBackoffRetry;
import java.util.concurrent.TimeUnit;

public class DistributedLock {
    private static final String LOCK_PATH = "/resource_lock";
    private static final String ZK_ADDRESS = "127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183";

    public static void main(String[] args) throws Exception {
        CuratorFramework client = CuratorFrameworkFactory.newClient(ZK_ADDRESS, new ExponentialBackoffRetry(1000, 3));
        client.start();

        // Krijojmë Mutex (Lock-un e shpërndarë)
        InterProcessMutex lock = new InterProcessMutex(client, LOCK_PATH);

        String clientName = "Klienti-" + System.currentTimeMillis() % 1000;

        try {
            System.out.println(clientName + " po pret për lock...");

            // Përpiqemi të marrim lock-un për maksimalisht 10 sekonda
            if (lock.acquire(10, TimeUnit.SECONDS)) {
                try {
                    System.out.println("--- " + clientName + " E MORI LOCK-UN! ---");
                    System.out.println(clientName + " po kryen punën (5 sekonda)...");
                    Thread.sleep(5000); // Simulojmë punën
                } finally {
                    System.out.println(clientName + " po lëshon lock-un.");
                    lock.release(); // Lëshimi i detyrueshëm
                }
            } else {
                System.out.println(clientName + " NUK mundi ta merrte lock-un (Timeout).");
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            client.close();
        }
    }
}