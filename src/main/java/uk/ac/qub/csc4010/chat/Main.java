package uk.ac.qub.csc4010.chat;

import uk.ac.qub.csc4010.chat.discovery.DiscoveredNetwork;
import uk.ac.qub.csc4010.chat.discovery.NetworkDiscoveryService;
import uk.ac.qub.csc4010.chat.net.FailureSimulator;
import uk.ac.qub.csc4010.chat.node.ChatNode;
import uk.ac.qub.csc4010.chat.node.NodeConfig;
import uk.ac.qub.csc4010.chat.protocol.Packet;
import uk.ac.qub.csc4010.chat.ui.CliConsole;
import uk.ac.qub.csc4010.chat.ui.SwingChatWindow;

import javax.swing.SwingUtilities;
import java.awt.GraphicsEnvironment;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Application entry point parsing CLI arguments and launching the UDP P2P node
 * with either the minimal Swing GUI or interactive terminal CLI.
 */
public final class Main {

    private Main() {
    }

    public static void main(String[] args) throws Exception {
        String bindHost = "0.0.0.0";
        int port = 0;
        String advertiseHost = null;
        String nickname = "Node-" + ThreadLocalRandom.current().nextInt(1000, 9999);
        String networkName = Packet.DEFAULT_NETWORK;
        boolean explicitNetwork = false;
        int discoveryPort = NetworkDiscoveryService.DEFAULT_DISCOVERY_PORT;
        boolean autoJoin = false;
        List<CliConsole.HostPort> bootstrapPeers = new ArrayList<>();
        boolean noGui = false;
        boolean startRobot = false;
        long robotIntervalMs = 2_500L;
        double dropRate = 0.0;
        int delayMs = 0;
        int fontSize = SwingChatWindow.DEFAULT_FONT_SIZE;

        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            switch (arg) {
                case "--host", "-H" -> bindHost = requireNext(args, ++i, arg);
                case "--port", "-p" -> port = Integer.parseInt(requireNext(args, ++i, arg));
                case "--advertise-host" -> advertiseHost = requireNext(args, ++i, arg);
                case "--nick", "-n" -> nickname = requireNext(args, ++i, arg);
                case "--network", "-N" -> {
                    networkName = requireNext(args, ++i, arg);
                    explicitNetwork = true;
                }
                case "--discovery-port" -> discoveryPort = Integer.parseInt(requireNext(args, ++i, arg));
                case "--auto-join" -> autoJoin = true;
                case "--peer", "-j" -> bootstrapPeers.add(CliConsole.parseHostPort(requireNext(args, ++i, arg)));
                case "--nogui", "--cli" -> noGui = true;
                case "--robot" -> {
                    startRobot = true;
                    if (i + 1 < args.length && !args[i + 1].startsWith("-")) {
                        robotIntervalMs = Long.parseLong(args[++i]);
                    }
                }
                case "--drop-rate" -> dropRate = Double.parseDouble(requireNext(args, ++i, arg));
                case "--delay-ms" -> delayMs = Integer.parseInt(requireNext(args, ++i, arg));
                case "--font-size" -> fontSize = Integer.parseInt(requireNext(args, ++i, arg));
                case "--help", "-h" -> {
                    printUsage();
                    return;
                }
                default -> {
                    System.err.println("Unknown option: " + arg);
                    printUsage();
                    System.exit(1);
                }
            }
        }

        NodeConfig config = NodeConfig.defaults(bindHost, port, advertiseHost, nickname, networkName, discoveryPort);
        FailureSimulator simulator = new FailureSimulator(dropRate, delayMs, false);
        ChatNode node = new ChatNode(config, simulator);
        node.start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (node.isRunning()) {
                node.close();
            }
        }, "p2p-shutdown-hook"));

        for (CliConsole.HostPort peer : bootstrapPeers) {
            node.joinPeer(peer.host(), peer.port());
        }

        if (autoJoin && bootstrapPeers.isEmpty()) {
            performAutoJoin(node, explicitNetwork ? networkName : null);
        }

        if (startRobot) {
            node.startRobot(robotIntervalMs);
        }

        if (noGui || GraphicsEnvironment.isHeadless()) {
            new CliConsole(node).runInteractiveLoop();
        } else {
            final int initialFontSize = fontSize;
            SwingUtilities.invokeLater(() -> {
                SwingChatWindow.configureUiFontDefaults(initialFontSize);
                SwingChatWindow win = new SwingChatWindow(node, initialFontSize);
                win.setVisible(true);
            });
        }
    }

    private static void performAutoJoin(ChatNode node, String preferredNetwork) throws InterruptedException {
        node.scanForNetworks();
        long deadline = System.currentTimeMillis() + 1_200L;
        while (System.currentTimeMillis() < deadline) {
            List<DiscoveredNetwork> nets = node.discoveredNetworks();
            if (!nets.isEmpty()) {
                if (preferredNetwork != null) {
                    if (node.joinDiscoveredNetwork(preferredNetwork)) {
                        return;
                    }
                } else {
                    node.joinDiscoveredNetwork(nets.get(0).networkName());
                    return;
                }
            }
            Thread.sleep(80L);
        }
    }

    private static String requireNext(String[] args, int index, String flag) {
        if (index >= args.length) {
            throw new IllegalArgumentException("Missing value for " + flag);
        }
        return args[index];
    }

    private static void printUsage() {
        System.out.println("""
                Usage: java -jar target/p2p-chat-1.0.0.jar [options]

                Options:
                  --host, -H <ip>             Local interface IP to bind (default: 0.0.0.0)
                  --port, -p <port>           UDP port to listen on (default: 0 = ephemeral)
                  --advertise-host <ip>       Explicit LAN IP to advertise across physical machines/VMs
                  --nick, -n <nickname>       Friendly display nickname for this node
                  --network, -N <name>        Chat network name (default: default)
                  --auto-join                 Auto-discover and join an active chat network with zero starter data
                  --discovery-port <port>     UDP multicast/broadcast port for network discovery (default: 54010)
                  --peer, -j <host:port>      Bootstrap peer address to join on startup (repeatable)
                  --nogui, --cli              Run interactive terminal CLI instead of Swing GUI
                  --robot [intervalMs]        Enable automated robot chat generation (default: 2500 ms)
                  --drop-rate <0.0..1.0>      Initial simulated UDP packet drop rate (default: 0.0)
                  --delay-ms <ms>             Initial simulated UDP packet delay in ms (default: 0)
                  --font-size <pt>            GUI base font size in points (default: 17)
                  --help, -h                  Show this help message""");
    }
}
