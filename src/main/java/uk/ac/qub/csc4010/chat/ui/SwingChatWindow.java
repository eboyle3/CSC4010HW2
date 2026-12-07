package uk.ac.qub.csc4010.chat.ui;

import uk.ac.qub.csc4010.chat.discovery.DiscoveredNetwork;
import uk.ac.qub.csc4010.chat.model.ChatItem;
import uk.ac.qub.csc4010.chat.model.IndexedChatItem;
import uk.ac.qub.csc4010.chat.model.ItemType;
import uk.ac.qub.csc4010.chat.model.PeerInfo;
import uk.ac.qub.csc4010.chat.model.Priority;
import uk.ac.qub.csc4010.chat.model.UserStatus;
import uk.ac.qub.csc4010.chat.node.ChatNode;
import uk.ac.qub.csc4010.chat.node.NodeListener;
import uk.ac.qub.csc4010.chat.protocol.PeerEndpoint;

import javax.swing.BorderFactory;
import javax.swing.BoxLayout;
import javax.swing.DefaultListModel;
import javax.swing.JButton;
import javax.swing.JCheckBox;
import javax.swing.JComboBox;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JList;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JSpinner;
import javax.swing.JSplitPane;
import javax.swing.JTabbedPane;
import javax.swing.JTable;
import javax.swing.JTextArea;
import javax.swing.JTextField;
import javax.swing.ListSelectionModel;
import javax.swing.SpinnerNumberModel;
import javax.swing.SwingUtilities;
import javax.swing.UIManager;
import javax.swing.WindowConstants;
import javax.swing.plaf.FontUIResource;
import javax.swing.table.AbstractTableModel;
import java.awt.BorderLayout;
import java.awt.Dimension;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.GraphicsEnvironment;
import java.awt.GridLayout;
import java.awt.Rectangle;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowEvent;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.Optional;

/**
 * Minimal Swing GUI exposing synchronised chat feed, network index & search/retrieval,
 * complex item composition (TEXT, TAGGED, STATUS), peer list, robot mode, and fault simulation.
 */
public final class SwingChatWindow extends JFrame implements NodeListener {

    public static final int DEFAULT_FONT_SIZE = 17;

    private final ChatNode node;
    private int currentFontSize;

    private final JLabel endpointLabel = new JLabel();
    private final JTextField nickField = new JTextField(9);
    private final JTextField joinPeerField = new JTextField("127.0.0.1:5001", 12);

    private final JTextArea chatFeedArea = new JTextArea();
    private final IndexTableModel indexTableModel = new IndexTableModel();
    private final JTable indexTable = new JTable(indexTableModel);
    private final JTextField searchField = new JTextField(14);
    private final JTextArea itemDetailArea = new JTextArea(5, 40);

    private final DiscoveredNetworksTableModel networksTableModel = new DiscoveredNetworksTableModel();
    private final JTable networksTable = new JTable(networksTableModel);
    private final JTextField networkNameField = new JTextField(10);

    private final DefaultListModel<String> peerListModel = new DefaultListModel<>();
    private final JList<String> peerJList = new JList<>(peerListModel);
    private final JLabel peersHeaderLabel = new JLabel("Active Peers (0)");
    private final JTextArea systemLogArea = new JTextArea(6, 20);
    private final JPanel rightPanel = new JPanel();

    private final JCheckBox robotCheck = new JCheckBox("Robot Auto-Chat");
    private final JSpinner robotIntervalSpinner;
    private final JSpinner dropRateSpinner;
    private final JSpinner delaySpinner;
    private final JCheckBox severCheck = new JCheckBox("Sever Link (Isolate)");

    private final JComboBox<ItemType> composeTypeBox = new JComboBox<>(ItemType.values());
    private final JTextField topicField = new JTextField("general", 8);
    private final JComboBox<Priority> priorityBox = new JComboBox<>(Priority.values());
    private final JComboBox<UserStatus> statusBox = new JComboBox<>(UserStatus.values());
    private final JPanel dynamicMetaPanel = new JPanel(new FlowLayout(FlowLayout.LEFT, 4, 0));
    private final JTextField messageInputField = new JTextField();
    private final JButton sendButton = new JButton("Send");

    public SwingChatWindow(ChatNode node) {
        this(node, DEFAULT_FONT_SIZE);
    }

    public SwingChatWindow(ChatNode node, int baseFontSize) {
        super("CSC4010 P2P Chat — " + node.nickname() + " [" + node.shortNodeId() + "]");
        this.node = node;
        this.currentFontSize = Math.max(11, Math.min(32, baseFontSize));

        this.robotIntervalSpinner = new JSpinner(new SpinnerNumberModel((int) node.robotIntervalMs(), 200, 60_000, 500));
        int initialDropPct = (int) Math.round(node.failureSimulator().dropRate() * 100.0);
        this.dropRateSpinner = new JSpinner(new SpinnerNumberModel(initialDropPct, 0, 100, 10));
        this.delaySpinner = new JSpinner(new SpinnerNumberModel(node.failureSimulator().delayMs(), 0, 10_000, 100));
        this.severCheck.setSelected(node.failureSimulator().isLinkSevered());
        this.robotCheck.setSelected(node.isRobotRunning());

        buildUi();
        node.addListener(this);
        refreshHeader();
        refreshViews(node.indexedItems());
        refreshPeers(node.activePeers());
        refreshDiscoveredNetworks(node.discoveredNetworks());

        setDefaultCloseOperation(WindowConstants.DISPOSE_ON_CLOSE);
        addWindowListener(new WindowAdapter() {
            @Override
            public void windowClosed(WindowEvent e) {
                node.removeListener(SwingChatWindow.this);
                if (node.isRunning()) {
                    node.close();
                }
            }
        });
    }

    private void buildUi() {
        setLayout(new BorderLayout(6, 6));

        // Top Bar: Identity & Join Network
        JPanel topPanel = new JPanel(new FlowLayout(FlowLayout.LEFT, 8, 4));
        topPanel.setBorder(BorderFactory.createTitledBorder("Node Identity & Network Connection"));
        nickField.setText(node.nickname());
        JButton setNickBtn = new JButton("Set Nick");
        setNickBtn.addActionListener(e -> updateNickname());

        JButton joinBtn = new JButton("Join Peer");
        joinBtn.addActionListener(e -> joinPeerFromField());
        joinPeerField.addActionListener(e -> joinPeerFromField());

        JButton fontDownBtn = new JButton("A-");
        JButton fontUpBtn = new JButton("A+");
        fontDownBtn.setToolTipText("Decrease GUI font size");
        fontUpBtn.setToolTipText("Increase GUI font size");
        fontDownBtn.addActionListener(e -> adjustFontSize(-2));
        fontUpBtn.addActionListener(e -> adjustFontSize(2));

        topPanel.add(endpointLabel);
        topPanel.add(new JLabel("Nick:"));
        topPanel.add(nickField);
        topPanel.add(setNickBtn);
        topPanel.add(new JLabel("Peer (host:port):"));
        topPanel.add(joinPeerField);
        topPanel.add(joinBtn);
        topPanel.add(fontDownBtn);
        topPanel.add(fontUpBtn);
        add(topPanel, BorderLayout.NORTH);

        // Center Tabs: 1) Chat Feed, 2) Data Index & Search/Retrieval, 3) Discovery
        JTabbedPane tabs = new JTabbedPane();

        JPanel chatTabPanel = new JPanel(new BorderLayout(4, 4));
        JPanel chatActionsBar = new JPanel(new FlowLayout(FlowLayout.LEFT, 8, 4));
        JButton clearLocalBtn = new JButton("Clear Local Copy");
        JButton rebuildBtn = new JButton("Rebuild from Network");
        JButton clearAndRebuildBtn = new JButton("Clear & Rebuild");

        clearLocalBtn.addActionListener(e -> {
            node.clearLocalData();
            itemDetailArea.setText("");
        });
        rebuildBtn.addActionListener(e -> {
            if (node.isRunning()) {
                node.rebuildFromNetwork();
            }
        });
        clearAndRebuildBtn.addActionListener(e -> {
            if (node.isRunning()) {
                itemDetailArea.setText("");
                node.clearAndRebuildFromNetwork();
            }
        });

        chatActionsBar.add(clearLocalBtn);
        chatActionsBar.add(rebuildBtn);
        chatActionsBar.add(clearAndRebuildBtn);

        chatFeedArea.setEditable(false);
        chatTabPanel.add(chatActionsBar, BorderLayout.NORTH);
        chatTabPanel.add(new JScrollPane(chatFeedArea), BorderLayout.CENTER);
        tabs.addTab("Synchronised Chat", chatTabPanel);

        JPanel indexPanel = new JPanel(new BorderLayout(4, 4));
        JPanel searchBar = new JPanel(new FlowLayout(FlowLayout.LEFT, 6, 4));
        JButton searchBtn = new JButton("Search");
        JButton clearSearchBtn = new JButton("Show All");
        JButton retrieveBtn = new JButton("Retrieve by #Index / ID");

        searchBtn.addActionListener(e -> applyIndexFilter());
        searchField.addActionListener(e -> applyIndexFilter());
        clearSearchBtn.addActionListener(e -> {
            searchField.setText("");
            applyIndexFilter();
        });
        retrieveBtn.addActionListener(e -> promptRetrieveByIndexOrId());

        searchBar.add(new JLabel("Filter/Search:"));
        searchBar.add(searchField);
        searchBar.add(searchBtn);
        searchBar.add(clearSearchBtn);
        searchBar.add(retrieveBtn);
        indexPanel.add(searchBar, BorderLayout.NORTH);

        indexTable.setSelectionMode(ListSelectionModel.SINGLE_SELECTION);
        indexTable.getSelectionModel().addListSelectionListener(e -> {
            if (!e.getValueIsAdjusting()) {
                int row = indexTable.getSelectedRow();
                if (row >= 0) {
                    showItemDetails(indexTableModel.getItemAt(row));
                }
            }
        });
        itemDetailArea.setEditable(false);
        itemDetailArea.setBorder(BorderFactory.createTitledBorder("Retrieved Item Details"));

        JSplitPane indexSplit = new JSplitPane(
                JSplitPane.VERTICAL_SPLIT,
                new JScrollPane(indexTable),
                new JScrollPane(itemDetailArea)
        );
        indexSplit.setResizeWeight(0.70);
        indexPanel.add(indexSplit, BorderLayout.CENTER);
        tabs.addTab("Network Index & Search", indexPanel);
        tabs.addTab("Discovery (Networks & Nodes)", buildDiscoveryPanel());

        // Right Sidebar: Peers, Robot & Failure Simulation, System Log
        rightPanel.setLayout(new BoxLayout(rightPanel, BoxLayout.Y_AXIS));

        JPanel peersPanel = new JPanel(new BorderLayout(4, 4));
        peersPanel.setBorder(BorderFactory.createTitledBorder("Mesh Peers"));
        peersPanel.add(peersHeaderLabel, BorderLayout.NORTH);
        peersPanel.add(new JScrollPane(peerJList), BorderLayout.CENTER);
        peersPanel.setPreferredSize(new Dimension(360, 160));

        JPanel simPanel = buildSimulationPanel();

        JPanel logPanel = new JPanel(new BorderLayout());
        logPanel.setBorder(BorderFactory.createTitledBorder("Middleware Events"));
        systemLogArea.setEditable(false);
        systemLogArea.setLineWrap(true);
        systemLogArea.setWrapStyleWord(true);
        logPanel.add(new JScrollPane(systemLogArea), BorderLayout.CENTER);

        rightPanel.add(peersPanel);
        rightPanel.add(simPanel);
        rightPanel.add(logPanel);

        JSplitPane mainSplit = new JSplitPane(JSplitPane.HORIZONTAL_SPLIT, tabs, rightPanel);
        mainSplit.setResizeWeight(0.72);
        add(mainSplit, BorderLayout.CENTER);

        // Bottom Composer
        add(buildComposerPanel(), BorderLayout.SOUTH);

        applyScaledFonts();

        Rectangle usableBounds = GraphicsEnvironment.getLocalGraphicsEnvironment().getMaximumWindowBounds();
        int width = Math.min(1320, Math.max(960, usableBounds.width - 60));
        int height = Math.min(860, Math.max(660, usableBounds.height - 60));
        setSize(width, height);
        setLocationByPlatform(true);
    }

    public static void configureUiFontDefaults(int baseFontSize) {
        int clamped = Math.max(11, Math.min(32, baseFontSize));
        Enumeration<Object> keys = UIManager.getDefaults().keys();
        while (keys.hasMoreElements()) {
            Object key = keys.nextElement();
            Object value = UIManager.get(key);
            if (value instanceof Font font) {
                UIManager.put(key, new FontUIResource(font.getName(), font.getStyle(), clamped));
            }
        }
    }

    private void adjustFontSize(int delta) {
        int nextSize = Math.max(11, Math.min(32, currentFontSize + delta));
        if (nextSize == currentFontSize) {
            return;
        }
        currentFontSize = nextSize;
        configureUiFontDefaults(currentFontSize);
        SwingUtilities.updateComponentTreeUI(this);
        applyScaledFonts();
        revalidate();
        repaint();
    }

    private void applyScaledFonts() {
        Font mainMono = new Font(Font.MONOSPACED, Font.PLAIN, currentFontSize);
        Font sideMono = new Font(Font.MONOSPACED, Font.PLAIN, Math.max(12, currentFontSize - 1));

        chatFeedArea.setFont(mainMono);
        itemDetailArea.setFont(mainMono);
        peerJList.setFont(sideMono);
        systemLogArea.setFont(sideMono);
        indexTable.setFont(new Font(Font.SANS_SERIF, Font.PLAIN, currentFontSize));
        if (indexTable.getTableHeader() != null) {
            indexTable.getTableHeader().setFont(new Font(Font.SANS_SERIF, Font.BOLD, currentFontSize));
        }
        int rowHeight = indexTable.getFontMetrics(indexTable.getFont()).getHeight() + 10;
        indexTable.setRowHeight(rowHeight);
        networksTable.setFont(new Font(Font.SANS_SERIF, Font.PLAIN, currentFontSize));
        if (networksTable.getTableHeader() != null) {
            networksTable.getTableHeader().setFont(new Font(Font.SANS_SERIF, Font.BOLD, currentFontSize));
        }
        networksTable.setRowHeight(rowHeight);
        rightPanel.setPreferredSize(new Dimension(Math.max(360, currentFontSize * 23), 560));
    }

    private JPanel buildDiscoveryPanel() {
        JPanel panel = new JPanel(new BorderLayout(6, 6));

        JPanel controls = new JPanel(new FlowLayout(FlowLayout.LEFT, 8, 6));
        networkNameField.setText(node.networkName());
        JButton setNetBtn = new JButton("Set / Create Network");
        setNetBtn.addActionListener(e -> updateNetworkName());
        networkNameField.addActionListener(e -> updateNetworkName());

        JButton scanNetsBtn = new JButton("Scan Networks");
        scanNetsBtn.addActionListener(e -> node.scanForNetworks());

        JButton joinNetBtn = new JButton("Join Selected Network");
        joinNetBtn.addActionListener(e -> joinSelectedDiscoveredNetwork());

        JButton discoverPeersBtn = new JButton("Discover Peers from Nodes");
        discoverPeersBtn.addActionListener(e -> node.discoverPeersFromConnectedNodes());

        controls.add(new JLabel("My Network:"));
        controls.add(networkNameField);
        controls.add(setNetBtn);
        controls.add(scanNetsBtn);
        controls.add(joinNetBtn);
        controls.add(discoverPeersBtn);
        panel.add(controls, BorderLayout.NORTH);

        networksTable.setSelectionMode(ListSelectionModel.SINGLE_SELECTION);
        JScrollPane tableScroll = new JScrollPane(networksTable);
        tableScroll.setBorder(BorderFactory.createTitledBorder(
                "Discovered Chat Networks on Host / LAN (Zero Starter Data Required)"
        ));
        panel.add(tableScroll, BorderLayout.CENTER);
        return panel;
    }

    private void updateNetworkName() {
        try {
            node.setNetworkName(networkNameField.getText());
            setTitle("CSC4010 P2P Chat — " + node.nickname()
                    + " [" + node.shortNodeId() + " | net: " + node.networkName() + "]");
            refreshHeader();
        } catch (IllegalArgumentException ex) {
            JOptionPane.showMessageDialog(this, ex.getMessage(), "Invalid Network Name", JOptionPane.WARNING_MESSAGE);
        }
    }

    private void joinSelectedDiscoveredNetwork() {
        int row = networksTable.getSelectedRow();
        DiscoveredNetwork selected = networksTableModel.getNetworkAt(row);
        if (selected == null) {
            JOptionPane.showMessageDialog(
                    this,
                    "Select a discovered chat network from the table first (or click 'Scan Networks').",
                    "Select Network",
                    JOptionPane.INFORMATION_MESSAGE
            );
            return;
        }
        if (node.joinDiscoveredNetwork(selected.networkName())) {
            networkNameField.setText(node.networkName());
            refreshHeader();
        } else {
            JOptionPane.showMessageDialog(
                    this,
                    "Could not join network '" + selected.networkName() + "'. Try scanning again.",
                    "Join Network",
                    JOptionPane.WARNING_MESSAGE
            );
        }
    }

    private JPanel buildSimulationPanel() {
        JPanel panel = new JPanel(new GridLayout(0, 1, 4, 4));
        panel.setBorder(BorderFactory.createTitledBorder("Robot & Failure Simulation"));

        JPanel robotRow = new JPanel(new FlowLayout(FlowLayout.LEFT, 4, 0));
        robotRow.add(robotCheck);
        robotRow.add(robotIntervalSpinner);
        robotRow.add(new JLabel("ms"));
        robotCheck.addActionListener(e -> {
            if (robotCheck.isSelected()) {
                int ms = (Integer) robotIntervalSpinner.getValue();
                node.startRobot(ms);
            } else {
                node.stopRobot();
            }
        });
        robotIntervalSpinner.addChangeListener(e -> {
            if (robotCheck.isSelected() && node.isRunning()) {
                node.startRobot((Integer) robotIntervalSpinner.getValue());
            }
        });

        JPanel dropRow = new JPanel(new FlowLayout(FlowLayout.LEFT, 4, 0));
        dropRow.add(new JLabel("UDP Drop %:"));
        dropRow.add(dropRateSpinner);
        dropRateSpinner.addChangeListener(e -> {
            int pct = (Integer) dropRateSpinner.getValue();
            node.failureSimulator().setDropRate(pct / 100.0);
            appendLog("Set simulated drop rate to " + pct + "%");
        });

        JPanel delayRow = new JPanel(new FlowLayout(FlowLayout.LEFT, 4, 0));
        delayRow.add(new JLabel("UDP Delay ms:"));
        delayRow.add(delaySpinner);
        delaySpinner.addChangeListener(e -> {
            int ms = (Integer) delaySpinner.getValue();
            node.failureSimulator().setDelayMs(ms);
            appendLog("Set simulated link delay to " + ms + " ms");
        });

        severCheck.addActionListener(e -> {
            node.failureSimulator().setLinkSevered(severCheck.isSelected());
            appendLog("Link severed (silent isolation): " + severCheck.isSelected());
        });

        JButton malformedBtn = new JButton("Inject Malformed UDP Packet");
        malformedBtn.addActionListener(e -> {
            if (node.isRunning()) {
                node.injectMalformedPacketToPeers("corrupt-crc");
            }
        });

        JButton crashBtn = new JButton("Simulate Crash (Force Kill Socket)");
        crashBtn.addActionListener(e -> {
            if (node.isRunning()) {
                node.simulateCrash();
                sendButton.setEnabled(false);
                crashBtn.setEnabled(false);
                malformedBtn.setEnabled(false);
                setTitle(getTitle() + " [CRASHED]");
            }
        });

        panel.add(robotRow);
        panel.add(dropRow);
        panel.add(delayRow);
        panel.add(severCheck);
        panel.add(malformedBtn);
        panel.add(crashBtn);
        return panel;
    }

    private JPanel buildComposerPanel() {
        JPanel composer = new JPanel(new BorderLayout(6, 4));
        composer.setBorder(BorderFactory.createTitledBorder("Send Data Item"));

        JPanel leftSelector = new JPanel(new FlowLayout(FlowLayout.LEFT, 4, 0));
        leftSelector.add(new JLabel("Type:"));
        leftSelector.add(composeTypeBox);
        leftSelector.add(dynamicMetaPanel);

        composeTypeBox.addActionListener(e -> refreshComposerFields());
        refreshComposerFields();

        messageInputField.addActionListener(e -> sendComposedItem());
        sendButton.addActionListener(e -> sendComposedItem());

        composer.add(leftSelector, BorderLayout.WEST);
        composer.add(messageInputField, BorderLayout.CENTER);
        composer.add(sendButton, BorderLayout.EAST);
        return composer;
    }

    private void refreshComposerFields() {
        dynamicMetaPanel.removeAll();
        ItemType selected = (ItemType) composeTypeBox.getSelectedItem();
        if (selected == ItemType.TAGGED) {
            dynamicMetaPanel.add(new JLabel("Topic:"));
            dynamicMetaPanel.add(topicField);
            dynamicMetaPanel.add(new JLabel("Priority:"));
            dynamicMetaPanel.add(priorityBox);
        } else if (selected == ItemType.STATUS) {
            dynamicMetaPanel.add(new JLabel("Status:"));
            dynamicMetaPanel.add(statusBox);
        }
        dynamicMetaPanel.revalidate();
        dynamicMetaPanel.repaint();
    }

    private void sendComposedItem() {
        if (!node.isRunning()) {
            JOptionPane.showMessageDialog(this, "Node is no longer running.", "Stopped", JOptionPane.WARNING_MESSAGE);
            return;
        }
        ItemType selected = (ItemType) composeTypeBox.getSelectedItem();
        String text = messageInputField.getText().trim();
        try {
            if (selected == ItemType.TEXT) {
                if (text.isEmpty()) {
                    return;
                }
                node.sendTextMessage(text);
            } else if (selected == ItemType.TAGGED) {
                if (text.isEmpty()) {
                    return;
                }
                Priority prio = (Priority) priorityBox.getSelectedItem();
                node.sendTaggedMessage(topicField.getText(), prio, text);
            } else if (selected == ItemType.STATUS) {
                UserStatus st = (UserStatus) statusBox.getSelectedItem();
                node.sendStatusUpdate(st, text);
            }
            messageInputField.setText("");
            refreshHeader();
        } catch (Exception ex) {
            JOptionPane.showMessageDialog(this, ex.getMessage(), "Send Error", JOptionPane.ERROR_MESSAGE);
        }
    }

    private void updateNickname() {
        try {
            node.setNickname(nickField.getText());
            setTitle("CSC4010 P2P Chat — " + node.nickname() + " [" + node.shortNodeId() + "]");
            refreshHeader();
        } catch (IllegalArgumentException ex) {
            JOptionPane.showMessageDialog(this, ex.getMessage(), "Invalid Nickname", JOptionPane.WARNING_MESSAGE);
        }
    }

    private void joinPeerFromField() {
        try {
            CliConsole.HostPort hp = CliConsole.parseHostPort(joinPeerField.getText().trim());
            node.joinPeer(hp.host(), hp.port());
        } catch (Exception ex) {
            JOptionPane.showMessageDialog(this, ex.getMessage(), "Join Peer Error", JOptionPane.ERROR_MESSAGE);
        }
    }

    private void promptRetrieveByIndexOrId() {
        String input = JOptionPane.showInputDialog(this, "Enter #Index (e.g. 1) or Item UUID/prefix:");
        if (input == null || input.isBlank()) {
            return;
        }
        String clean = input.trim().startsWith("#") ? input.trim().substring(1) : input.trim();
        Optional<IndexedChatItem> found = Optional.empty();
        try {
            found = node.retrieveByIndex(Integer.parseInt(clean));
        } catch (NumberFormatException ignored) {
        }
        if (found.isEmpty()) {
            found = node.retrieveById(clean);
        }
        if (found.isPresent()) {
            showItemDetails(found.get());
        } else {
            JOptionPane.showMessageDialog(this, "No item found for: " + input, "Not Found", JOptionPane.INFORMATION_MESSAGE);
        }
    }

    private void showItemDetails(IndexedChatItem indexed) {
        if (indexed == null) {
            return;
        }
        ChatItem item = indexed.item();
        StringBuilder sb = new StringBuilder();
        sb.append("Index: #").append(indexed.index())
                .append(" | Item UUID: ").append(item.itemId()).append('\n');
        sb.append("Sender: ").append(item.originNickname())
                .append(" (Node UUID: ").append(item.originNodeId()).append(")\n");
        sb.append("Lamport Clock: ").append(item.lamportTimestamp())
                .append(" | Time: ").append(item.formattedTime())
                .append(" | Type: ").append(item.type());
        if (!item.topic().isEmpty()) {
            sb.append(" | Topic: ").append(item.topic());
        }
        sb.append(" | Priority: ").append(item.priority());
        if (item.status() != null) {
            sb.append(" | Status: ").append(item.status());
        }
        sb.append("\nContent: ").append(item.content());
        itemDetailArea.setText(sb.toString());
        itemDetailArea.setCaretPosition(0);
    }

    private void applyIndexFilter() {
        String q = searchField.getText();
        List<IndexedChatItem> filtered = (q == null || q.isBlank()) ? node.indexedItems() : node.searchItems(q);
        indexTableModel.setItems(filtered);
    }

    private void refreshHeader() {
        endpointLabel.setText(String.format(
                "Net: %s | Node: %s | UDP: %s:%d | L:%d",
                node.networkName(),
                node.shortNodeId(),
                node.localDisplayAddress(),
                node.listenPort(),
                node.currentLamportClock()
        ));
    }

    private void refreshViews(List<IndexedChatItem> orderedItems) {
        StringBuilder sb = new StringBuilder();
        for (IndexedChatItem item : orderedItems) {
            sb.append(item.formatLine()).append('\n');
        }
        chatFeedArea.setText(sb.toString());
        chatFeedArea.setCaretPosition(chatFeedArea.getDocument().getLength());

        String query = searchField.getText();
        if (query == null || query.isBlank()) {
            indexTableModel.setItems(orderedItems);
        } else {
            indexTableModel.setItems(node.searchItems(query));
        }
        refreshHeader();
    }

    private void refreshPeers(List<PeerInfo> peers) {
        peersHeaderLabel.setText("Active Peers (" + peers.size() + ")");
        peerListModel.clear();
        for (PeerInfo p : peers) {
            peerListModel.addElement(p.toString());
        }
    }

    private void refreshDiscoveredNetworks(List<DiscoveredNetwork> networks) {
        networksTableModel.setNetworks(networks);
    }

    private void appendLog(String msg) {
        systemLogArea.append(msg + "\n");
        systemLogArea.setCaretPosition(systemLogArea.getDocument().getLength());
        refreshHeader();
    }

    @Override
    public void onItemsUpdated(List<IndexedChatItem> orderedItems, IndexedChatItem latestAdded) {
        SwingUtilities.invokeLater(() -> refreshViews(orderedItems));
    }

    @Override
    public void onPeersUpdated(List<PeerInfo> activePeers) {
        SwingUtilities.invokeLater(() -> refreshPeers(activePeers));
    }

    @Override
    public void onNetworksDiscovered(List<DiscoveredNetwork> networks) {
        SwingUtilities.invokeLater(() -> refreshDiscoveredNetworks(networks));
    }

    @Override
    public void onSystemEvent(String message) {
        SwingUtilities.invokeLater(() -> appendLog(message));
    }

    private static final class IndexTableModel extends AbstractTableModel {
        private static final String[] COLS = {"#Idx", "Item ID", "Lamport", "Type", "Sender", "Tag / Status", "Content"};
        private List<IndexedChatItem> rows = new ArrayList<>();

        void setItems(List<IndexedChatItem> items) {
            this.rows = new ArrayList<>(items);
            fireTableDataChanged();
        }

        IndexedChatItem getItemAt(int row) {
            return (row >= 0 && row < rows.size()) ? rows.get(row) : null;
        }

        @Override
        public int getRowCount() {
            return rows.size();
        }

        @Override
        public int getColumnCount() {
            return COLS.length;
        }

        @Override
        public String getColumnName(int column) {
            return COLS[column];
        }

        @Override
        public Object getValueAt(int rowIndex, int columnIndex) {
            IndexedChatItem row = rows.get(rowIndex);
            ChatItem c = row.item();
            return switch (columnIndex) {
                case 0 -> "#" + row.index();
                case 1 -> c.shortItemId();
                case 2 -> c.lamportTimestamp();
                case 3 -> c.type();
                case 4 -> c.originNickname() + " (" + c.shortNodeId() + ")";
                case 5 -> switch (c.type()) {
                    case TEXT -> "-";
                    case TAGGED -> c.topic() + " [" + c.priority() + "]";
                    case STATUS -> String.valueOf(c.status());
                };
                case 6 -> c.content();
                default -> "";
            };
        }
    }

    private static final class DiscoveredNetworksTableModel extends AbstractTableModel {
        private static final String[] COLS = {"Network Name", "Est. Nodes", "Items", "Discovered Seed Nodes"};
        private List<DiscoveredNetwork> rows = new ArrayList<>();

        void setNetworks(List<DiscoveredNetwork> networks) {
            this.rows = new ArrayList<>(networks);
            fireTableDataChanged();
        }

        DiscoveredNetwork getNetworkAt(int row) {
            return (row >= 0 && row < rows.size()) ? rows.get(row) : null;
        }

        @Override
        public int getRowCount() {
            return rows.size();
        }

        @Override
        public int getColumnCount() {
            return COLS.length;
        }

        @Override
        public String getColumnName(int column) {
            return COLS[column];
        }

        @Override
        public Object getValueAt(int rowIndex, int columnIndex) {
            DiscoveredNetwork net = rows.get(rowIndex);
            return switch (columnIndex) {
                case 0 -> net.networkName();
                case 1 -> net.estimatedNodeCount();
                case 2 -> net.maxObservedItemCount();
                case 3 -> {
                    StringBuilder sb = new StringBuilder();
                    for (PeerEndpoint p : net.seedNodes()) {
                        if (!sb.isEmpty()) {
                            sb.append(", ");
                        }
                        sb.append(p.nickname()).append(" (").append(p.host()).append(":").append(p.port()).append(")");
                    }
                    yield sb.toString();
                }
                default -> "";
            };
        }
    }
}
