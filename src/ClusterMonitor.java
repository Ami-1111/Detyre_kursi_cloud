import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.curator.retry.ExponentialBackoffRetry;

public class ClusterMonitor {
    private static final String MONITOR_PATH = "/live_nodes";

    public static void main(String[] args) throws Exception {
        String connectionString = "127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183";

        CuratorFramework client = CuratorFrameworkFactory.newClient(
                connectionString, new ExponentialBackoffRetry(1000, 3));
        client.start();

        // Krijojmë path-in kryesor nëse nuk ekziston
        if (client.checkExists().forPath(MONITOR_PATH) == null) {
            client.create().creatingParentsIfNeeded().forPath(MONITOR_PATH);
        }

        System.out.println("Monitoruesi u nis... Po vëzhgoj nyjet te " + MONITOR_PATH);

        // Përdorim CuratorCache për të dëgjuar ndryshimet në kohë reale
        CuratorCache cache = CuratorCache.build(client, MONITOR_PATH);
        CuratorCacheListener listener = CuratorCacheListener.builder()
                .forCreates(node -> System.out.println("Node i RI u zbulua: " + node.getPath()))
                .forDeletes(oldNode -> System.out.println("ALARM: Node u FIK (u fshi): " + oldNode.getPath()))
                .build();

        cache.listenable().addListener(listener);
        cache.start();

        // E mbajmë programin ndezur
        Thread.sleep(Long.MAX_VALUE);
    }
}
