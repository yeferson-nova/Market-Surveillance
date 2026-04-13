package com.ynova.marketsurveillance;

import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;


public class BinanceWebSocketClient extends WebSocketClient {

    private static final Logger log = LoggerFactory.getLogger(BinanceWebSocketClient.class);
    private static final String BINANCE_URL = "wss://stream.binance.com:9443/ws/btcusdt@aggTrade";

    private final TradeKafkaProducer kafkaProducer;

    public BinanceWebSocketClient(TradeKafkaProducer kafkaProducer) throws Exception {
        super(new URI(BINANCE_URL));
        this.kafkaProducer = kafkaProducer;
    }

    @Override
    public void onOpen(ServerHandshake handshake) {
        log.info("Conectado a Binance WebSocket. Escuchando trades de BTCUSDT...");
    }

    @Override
    public void onMessage(String message) {
        try {
            Trade trade = Trade.fromJson(message);
            System.out.println("[TRADE → KAFKA] " + trade);

            kafkaProducer.send(trade.symbol(), message);
        } catch (Exception e) {
            System.out.println("[ERROR] " + e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    @Override
    public void onClose(int code, String reason, boolean remote) {
        log.warn("Conexión cerrada. Código: {}, Razón: {}", code, reason);
    }

    @Override
    public void onError(Exception ex) {
        log.error("Error en WebSocket: {}", ex.getMessage());
    }

    public static void main(String[] args) throws Exception {
        try (TradeKafkaProducer producer = new TradeKafkaProducer()) {
            BinanceWebSocketClient client = new BinanceWebSocketClient(producer);
            client.connect();

            System.out.println("Publicando trades en Kafka por 30 segundos...");
            Thread.sleep(30_000);
            client.close();
        }
        System.out.println("Producer cerrado. Trades publicados en topic 'trades'.");
    }
}
