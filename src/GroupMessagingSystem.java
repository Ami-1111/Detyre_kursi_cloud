import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.curator.framework.recipes.nodes.GroupMember;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.CreateMode;

import java.util.Scanner;

public class GroupMessagingSystem {
    private static final String ZK_ADDRESS = "127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183";
    private static final String BASE_PATH = "/messaging";

    public static void main(String[] args) throws Exception {
        CuratorFramework client = CuratorFrameworkFactory.newClient(ZK_ADDRESS, new ExponentialBackoffRetry(1000, 3));
        client.start();

        Scanner scanner = new Scanner(System.in);
        System.out.print("Shkruaj emrin e Grupit (psh. Grupi1): ");
        String groupName = scanner.nextLine();
        System.out.print("Shkruaj emrin tënd: ");
        String userName = scanner.nextLine();

        String groupPath = BASE_PATH + "/" + groupName;
        String membersPath = groupPath + "/members";
        String messagesPath = groupPath + "/messages";

        // 1. Dynamic Membership: Regjistrimi i anëtarit
        GroupMember groupMember = new GroupMember(client, membersPath, userName);
        groupMember.start();

        // 2. Broadcasting: Dëgjimi për mesazhe të reja
        CuratorCache cache = CuratorCache.build(client, messagesPath);
        CuratorCacheListener listener = CuratorCacheListener.builder()
                .forCreates(node -> {
                    String msg = new String(node.getData());
                    if (!msg.contains(userName + ":")) { // Mos e shfaq mesazhin që dërgove vetë
                        System.out.println("\n[BROADCAST]: " + msg);
                    }
                })
                .build();
        cache.listenable().addListener(listener);
        cache.start();

        System.out.println("\n--- Mirësevini në " + groupName + ", " + userName + "! ---");
        System.out.println("Shkruaj mesazhin (ose 'exit' për t'u larguar):");

        // 3. Dërgimi i mesazheve
        while (true) {
            String text = scanner.nextLine();
            if (text.equalsIgnoreCase("exit")) break;

            String fullMessage = userName + ": " + text;
            client.create()
                    .creatingParentsIfNeeded()
                    .withMode(CreateMode.EPHEMERAL_SEQUENTIAL) // Mesazhet fshihen pas pak ose lihen sipas nevojës
                    .forPath(messagesPath + "/msg-", fullMessage.getBytes());
        }

        groupMember.close();
        cache.close();
        client.close();
    }
}
