import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.queue.DistributedQueue;
import org.apache.curator.framework.recipes.queue.QueueBuilder;
import org.apache.curator.framework.recipes.queue.QueueConsumer;
import org.apache.curator.framework.recipes.queue.QueueSerializer;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.retry.ExponentialBackoffRetry;

public class DistributedQueueSystem {
    private static final String QUEUE_PATH = "/distributed_queue";
    private static final String ZK_ADDRESS = "127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183";

    public static void main(String[] args) throws Exception {
        CuratorFramework client = CuratorFrameworkFactory.newClient(ZK_ADDRESS, new ExponentialBackoffRetry(1000, 3));
        client.start();

        // Serializer: Si i kthejmë të dhënat në Byte që t'i kuptojë rrjeti
        QueueSerializer<String> serializer = new QueueSerializer<String>() {
            @Override public byte[] serialize(String item) { return item.getBytes(); }
            @Override public String deserialize(byte[] bytes) { return new String(bytes); }
        };

        // Consumer: Logjika që ekzekutohet kur vjen një mesazh
        QueueConsumer<String> consumer = new QueueConsumer<String>() {
            @Override
            public void consumeMessage(String message) {
                System.out.println("CONSUMER: Mora mesazhin: " + message);
            }
            @Override
            public void stateChanged(CuratorFramework client, ConnectionState newState) {
                System.out.println("Statusi i lidhjes ndryshoi: " + newState);
            }
        };

        // Ndërtimi i Queue
        DistributedQueue<String> queue = QueueBuilder.builder(client, consumer, serializer, QUEUE_PATH).buildQueue();
        queue.start();

        // Simulojmë një Producer që shton mesazhe
        String producerID = "Producer-" + System.currentTimeMillis() % 1000;
        for (int i = 1; i <= 5; i++) {
            String msg = "Detyra_" + i + " nga " + producerID;
            System.out.println(producerID + " po shton: " + msg);
            queue.put(msg);
            Thread.sleep(1000); // Hapësirë mes mesazheve
        }

        Thread.sleep(10000); // E mbajmë hapur që të shohim konsumimin
        queue.close();
        client.close();
    }
}
