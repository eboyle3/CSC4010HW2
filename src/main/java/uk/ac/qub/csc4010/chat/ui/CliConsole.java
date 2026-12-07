package uk.ac.qub.csc4010.chat.ui;

import uk.ac.qub.csc4010.chat.discovery.DiscoveredNetwork;
import uk.ac.qub.csc4010.chat.model.ChatItem;
import uk.ac.qub.csc4010.chat.model.IndexedChatItem;
import uk.ac.qub.csc4010.chat.model.PeerInfo;
import uk.ac.qub.csc4010.chat.model.Priority;
import uk.ac.qub.csc4010.chat.model.UserStatus;
import uk.ac.qub.csc4010.chat.node.ChatNode;
import uk.ac.qub.csc4010.chat.node.NodeListener;
import uk.ac.qub.csc4010.chat.protocol.PeerEndpoint;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/**
 * Interactive terminal interface for headless/VM execution and scripting.
 */
public final class CliConsole implements NodeListener {
    private final ChatNode node;

    public CliConsole(ChatNode node) {
        this.node = node;
    }

    public void runInteractiveLoop() {
        node.addListener(this);
        printBanner();

        try (BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            String line;
            while (node.isRunning() && (line = reader.readLine()) != null) {
                String trimmed = line.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                if (!trimmed.startsWith("/")) {
                    node.sendTextMessage(trimmed);
                    continue;
                }
                if (!handleCommand(trimmed)) {
                    break;
                }
            }
        } catch (IOException e) {
            System.err.println("CLI input closed: " + e.getMessage());
        } finally {
            node.removeListener(this);
            if (node.isRunning()) {
                node.close();
            }
        }
    }

    private boolean handleCommand(String raw) {
        String[] parts = raw.split("\\s+", 4);
        String cmd = parts[0].toLowerCase(Locale.ROOT);
        try {
            switch (cmd) {
                case "/help" -> printHelp();
                case "/info" -> printNodeInfo();
                case "/peers" -> printPeers();
                case "/discover-peers" -> {
                    node.discoverPeersFromConnectedNodes();
                    sleepQuietly(150L);
                    printPeers();
                }
                case "/networks", "/discover-nets" -> {
                    node.scanForNetworks();
                    sleepQuietly(200L);
                    printDiscoveredNetworks();
                }
                case "/join-net" -> {
                    String netArg = raw.substring(cmd.length()).trim();
                    if (netArg.isEmpty()) {
                        System.out.println("Usage: /join-net <networkName>");
                    } else {
                        if (!node.joinDiscoveredNetwork(netArg)) {
                            node.scanForNetworks();
                            sleepQuietly(250L);
                            if (!node.joinDiscoveredNetwork(netArg)) {
                                System.out.println("Chat network '" + netArg + "' not found via discovery.");
                            }
                        }
                    }
                }
                case "/network" -> {
                    String netArg = raw.substring(cmd.length()).trim();
                    if (netArg.isEmpty()) {
                        System.out.println("Current network: " + node.networkName() + " (Usage: /network <name>)");
                    } else {
                        node.setNetworkName(netArg);
                    }
                }
                case "/messages" -> printMessages(node.indexedItems(), "Synchronised Chat Messages");
                case "/index" -> printIndexTable(node.indexedItems(), "Network Data Index");
                case "/clear" -> node.clearLocalData();
                case "/rebuild" -> node.clearAndRebuildFromNetwork();
                case "/join" -> {
                    if (parts.length < 2) {
                        System.out.println("Usage: /join <host>:<port>");
                    } else {
                        HostPort hp = parseHostPort(parts[1]);
                        node.joinPeer(hp.host(), hp.port());
                    }
                }
                case "/nick" -> {
                    String arg = raw.substring(cmd.length()).trim();
                    if (arg.isEmpty()) {
                        System.out.println("Usage: /nick <friendlyName>");
                    } else {
                        node.setNickname(arg);
                    }
                }
                case "/tag" -> {
                    if (parts.length < 4) {
                        System.out.println("Usage: /tag <topic> <LOW|NORMAL|HIGH|URGENT> <message>");
                    } else {
                        Priority priority = Priority.valueOf(parts[2].toUpperCase(Locale.ROOT));
                        node.sendTaggedMessage(parts[1], priority, parts[3]);
                    }
                }
                case "/status" -> {
                    if (parts.length < 2) {
                        System.out.println("Usage: /status <ONLINE|BUSY|AWAY|DO_NOT_DISTURB> [note]");
                    } else {
                        UserStatus status = UserStatus.valueOf(parts[1].toUpperCase(Locale.ROOT));
                        String note = raw.replaceFirst("^\\S+\\s+\\S+\\s*", "");
                        node.sendStatusUpdate(status, note);
                    }
                }
                case "/get" -> {
                    if (parts.length < 2) {
                        System.out.println("Usage: /get <indexNumber | itemUuidOrPrefix>");
                    } else {
                        retrieveAndPrint(parts[1]);
                    }
                }
                case "/search" -> {
                    String query = raw.substring(cmd.length()).trim();
                    List<IndexedChatItem> results = node.searchItems(query);
                    printIndexTable(results, "Search Results for '" + query + "'");
                }
                case "/robot" -> handleRobotCommand(parts);
                case "/fail" -> {
                    if (!handleFailCommand(parts)) {
                        return false;
                    }
                }
                case "/quit", "/exit" -> {
                    node.close();
                    return false;
                }
                default -> System.out.println("Unknown command '" + cmd + "'. Type /help for options.");
            }
        } catch (IllegalArgumentException iae) {
            System.out.println("Invalid argument: " + iae.getMessage());
        }
        return true;
    }

    private void handleRobotCommand(String[] parts) {
        if (parts.length < 2) {
            System.out.println("Usage: /robot start [intervalMs] | /robot stop");
            return;
        }
        String sub = parts[1].toLowerCase(Locale.ROOT);
        if ("start".equals(sub)) {
            long ms = parts.length >= 3 ? Long.parseLong(parts[2]) : 2_500L;
            node.startRobot(ms);
        } else if ("stop".equals(sub)) {
            node.stopRobot();
        } else {
            System.out.println("Usage: /robot start [intervalMs] | /robot stop");
        }
    }

    private boolean handleFailCommand(String[] parts) {
        if (parts.length < 2) {
            System.out.println("Current fault settings: " + node.failureSimulator());
            System.out.println("Usage: /fail drop <0..100> | /fail delay <ms> | /fail sever <on|off> "
                    + "| /fail malformed [corrupt-crc|bad-header|truncated|binary] | /fail crash");
            return true;
        }
        String sub = parts[1].toLowerCase(Locale.ROOT);
        switch (sub) {
            case "drop" -> {
                double pct = Double.parseDouble(parts[2]);
                node.failureSimulator().setDropRate(pct / 100.0);
                System.out.println("Packet drop rate set to " + pct + "%");
            }
            case "delay" -> {
                int ms = Integer.parseInt(parts[2]);
                node.failureSimulator().setDelayMs(ms);
                System.out.println("Simulated network delay set to " + ms + " ms");
            }
            case "sever" -> {
                boolean on = "on".equalsIgnoreCase(parts[2]) || "true".equalsIgnoreCase(parts[2]);
                node.failureSimulator().setLinkSevered(on);
                System.out.println("Link isolation set to " + on);
            }
            case "malformed" -> {
                String mode = parts.length >= 3 ? parts[2] : "corrupt-crc";
                node.injectMalformedPacketToPeers(mode);
            }
            case "crash" -> {
                node.simulateCrash();
                return false;
            }
            default -> System.out.println("Unknown /fail option: " + sub);
        }
        return true;
    }

    private void retrieveAndPrint(String token) {
        String clean = token.startsWith("#") ? token.substring(1) : token;
        Optional<IndexedChatItem> found = Optional.empty();
        try {
            int idx = Integer.parseInt(clean);
            found = node.retrieveByIndex(idx);
        } catch (NumberFormatException ignored) {
        }
        if (found.isEmpty()) {
            found = node.retrieveById(clean);
        }
        if (found.isEmpty()) {
            System.out.println("No item found matching index/ID: " + token);
            return;
        }
        IndexedChatItem indexed = found.get();
        ChatItem item = indexed.item();
        System.out.println("--- Retrieved Item #" + indexed.index() + " ---");
        System.out.println("  Network Index : #" + indexed.index());
        System.out.println("  Item UUID     : " + item.itemId());
        System.out.println("  Origin Node   : " + item.originNickname() + " (" + item.originNodeId() + ")");
        System.out.println("  Lamport Clock : " + item.lamportTimestamp());
        System.out.println("  Wall Time     : " + item.formattedTime());
        System.out.println("  Type          : " + item.type());
        if (!item.topic().isEmpty()) {
            System.out.println("  Topic/Tag     : " + item.topic());
        }
        System.out.println("  Priority      : " + item.priority());
        if (item.status() != null) {
            System.out.println("  User Status   : " + item.status());
        }
        System.out.println("  Content       : " + item.content());
    }

    private void printBanner() {
        System.out.println("============================================================");
        System.out.println(" CSC4010 P2P Distributed Chat (UDP CLI Mode)");
        printNodeInfo();
        System.out.println(" Type any text to chat, or /help for commands.");
        System.out.println("============================================================");
    }

    private void printNodeInfo() {
        System.out.println(" Chat Network  : " + node.networkName());
        System.out.println(" Node Nickname : " + node.nickname());
        System.out.println(" Unique NodeID : " + node.nodeId());
        System.out.println(" UDP Endpoint  : " + node.localDisplayAddress() + ":" + node.listenPort());
        System.out.println(" Lamport Clock : " + node.currentLamportClock());
        System.out.println(" Active Peers  : " + node.activePeers().size()
                + " | Discovered Nets: " + node.discoveredNetworks().size()
                + " | Stored Items: " + node.dataStore().size()
                + " | Malformed Rejected: " + node.malformedPacketsRejected());
        System.out.println(" Fault Sim     : " + node.failureSimulator());
    }

    private void printDiscoveredNetworks() {
        List<DiscoveredNetwork> nets = node.discoveredNetworks();
        if (nets.isEmpty()) {
            System.out.println("No external chat networks discovered yet on local host/LAN.");
            return;
        }
        System.out.println("--- Discovered Chat Networks (" + nets.size() + ") ---");
        for (DiscoveredNetwork net : nets) {
            StringBuilder seeds = new StringBuilder();
            for (PeerEndpoint s : net.seedNodes()) {
                if (!seeds.isEmpty()) {
                    seeds.append(", ");
                }
                seeds.append(s.nickname()).append("@").append(s.host()).append(":").append(s.port());
            }
            System.out.printf("  * %-16s | estNodes=%d | items=%d | seeds=[%s]%n",
                    net.networkName(), net.estimatedNodeCount(), net.maxObservedItemCount(), seeds);
        }
    }

    private void printPeers() {
        List<PeerInfo> peers = node.activePeers();
        if (peers.isEmpty()) {
            System.out.println("No active peers connected.");
            return;
        }
        System.out.println("--- Active Peers (" + peers.size() + ") ---");
        for (PeerInfo p : peers) {
            System.out.println("  * " + p.nickname() + " [nodeId=" + p.nodeId() + "] @ "
                    + p.address().getHostString() + ":" + p.address().getPort());
        }
    }

    private void printMessages(List<IndexedChatItem> items, String title) {
        System.out.println("--- " + title + " (" + items.size() + ") ---");
        for (IndexedChatItem item : items) {
            System.out.println("  " + item.formatLine());
        }
    }

    private void printIndexTable(List<IndexedChatItem> items, String title) {
        System.out.println("--- " + title + " (" + items.size() + ") ---");
        System.out.printf("  %-5s %-10s %-7s %-8s %-18s %-16s %s%n",
                "Idx", "ItemID", "Lamport", "Type", "Sender(Node)", "Meta", "Summary");
        for (IndexedChatItem idxItem : items) {
            ChatItem c = idxItem.item();
            String meta = switch (c.type()) {
                case TEXT -> "-";
                case TAGGED -> c.topic() + "/" + c.priority();
                case STATUS -> String.valueOf(c.status());
            };
            String sender = c.originNickname() + "(" + c.shortNodeId() + ")";
            System.out.printf("  #%-4d %-10s %-7d %-8s %-18s %-16s %s%n",
                    idxItem.index(),
                    c.shortItemId(),
                    c.lamportTimestamp(),
                    c.type(),
                    truncate(sender, 18),
                    truncate(meta, 16),
                    truncate(c.content(), 48));
        }
    }

    private void printHelp() {
        System.out.println("""
                Commands:
                  <message>                                   Send standard TEXT message
                  /tag <topic> <LOW|NORMAL|HIGH|URGENT> <msg> Send categorised/tagged message
                  /status <ONLINE|BUSY|AWAY|DO_NOT_DISTURB> [note] Send status update item
                  /messages                                   Show all ordered chat items
                  /index                                      Show network index table
                  /get <index|itemId>                         Retrieve full item by index or UUID
                  /search <query>                             Search indexed items
                  /clear                                      Clear local copy of chat data
                  /rebuild                                    Clear local copy and rebuild from network peers
                  /join <host>:<port>                         Join network via known peer IP:port
                  /networks                                   Scan & list chat networks without starter data
                  /join-net <networkName>                     Join a discovered chat network by name
                  /network <name>                             Switch/create a named chat network
                  /peers                                      List connected peers
                  /discover-peers                             Query connected peers to discover other nodes
                  /nick <name>                                Update friendly nickname
                  /robot start [ms] | /robot stop             Automated robot chat generator
                  /fail drop <0..100> | delay <ms> | sever <on|off> | malformed [mode] | crash
                  /info                                       Display local node details
                  /quit                                       Gracefully leave and exit""");
    }

    @Override
    public void onItemsUpdated(List<IndexedChatItem> orderedItems, IndexedChatItem latestAdded) {
        if (latestAdded != null) {
            System.out.println(latestAdded.formatLine());
        }
    }

    @Override
    public void onSystemEvent(String message) {
        System.out.println("[SYSTEM] " + message);
    }

    public record HostPort(String host, int port) {
    }

    public static HostPort parseHostPort(String spec) {
        int colon = spec.lastIndexOf(':');
        if (colon <= 0 || colon == spec.length() - 1) {
            throw new IllegalArgumentException("Expected <host>:<port>, got: " + spec);
        }
        String host = spec.substring(0, colon).trim();
        int port = Integer.parseInt(spec.substring(colon + 1).trim());
        return new HostPort(host, port);
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    private static String truncate(String s, int max) {
        if (s == null) {
            return "";
        }
        return s.length() <= max ? s : s.substring(0, max - 1) + "…";
    }
}
