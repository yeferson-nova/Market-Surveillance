package com.ynova.marketsurveillance;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.beam.sdk.coders.CustomCoder;

import java.io.*;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Trade(
        @JsonProperty("s") String symbol,
        @JsonProperty("p") double price,
        @JsonProperty("q") double quantity,
        @JsonProperty("T") long timestamp,
        @JsonProperty("m") boolean isSell
) implements Serializable {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public String toString() {
        return "[%s] precio=%.2f qty=%.5f %s".formatted(
                symbol, price, quantity, isSell ? "VENTA" : "COMPRA");
    }

    public static Trade fromJson(String json) throws IOException {
        return MAPPER.readValue(json, Trade.class);
    }

    public static class TradeCoder extends CustomCoder<Trade> {

        public static TradeCoder of() {
            return new TradeCoder();
        }

        @Override
        public void encode(Trade trade, OutputStream outStream) throws IOException {
            byte[] bytes = MAPPER.writeValueAsBytes(trade);
            DataOutputStream dos = new DataOutputStream(outStream);
            dos.writeInt(bytes.length);
            dos.write(bytes);
        }

        @Override
        public Trade decode(InputStream inStream) throws IOException {
            DataInputStream dis = new DataInputStream(inStream);
            int length = dis.readInt();
            byte[] bytes = dis.readNBytes(length);
            return MAPPER.readValue(bytes, Trade.class);
        }
    }
}