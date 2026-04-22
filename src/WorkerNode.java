import org.apache.zookeeper.CreateMode;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;

public class WorkerNode {
    public static void main(String[] args) throws Exception {
        String nodeName = "Server_2"; // Ndryshoje në Server_2, Server_3 kur ta nisesh përsëri
        String connectionString = "127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183";

        CuratorFramework client = CuratorFrameworkFactory.newClient(
                connectionString, new ExponentialBackoffRetry(1000, 3));
        client.start();

        String path = "/live_nodes/" + nodeName;

        // Krijojmë EPHEMERAL node - ky fshihet automatikisht nëse ky program mbyllet
        client.create()
                .withMode(CreateMode.EPHEMERAL)
                .forPath(path, "Aktiv".getBytes());

        System.out.println(nodeName + " është online dhe po regjistrohet...");

        Thread.sleep(Long.MAX_VALUE);
    }
}
