package com.ynova.marketsurveillance;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.kafka.KafkaIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.joda.time.Duration;
import org.apache.beam.sdk.transforms.Combine;


public class MarketSurveillancePipeline {

    static class ParseTradeFn extends DoFn<KV<String, String>, Trade> {

        @ProcessElement
        public void processElement(@Element KV<String, String> record,
                                   OutputReceiver<Trade> out) {
            try {
                Trade trade = Trade.fromJson(record.getValue());
                System.out.println("[BEAM] " + trade);
                out.output(trade);
            } catch (Exception e) {
                System.out.println("[BEAM ERROR] " + e.getMessage());
            }
        }
    }

    public static void main(String[] args) {
        var options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        pipeline
                .apply("ReadFromKafka", KafkaIO.<String, String>read()
                        .withBootstrapServers("localhost:9092")
                        .withTopic("trades")
                        .withKeyDeserializer(StringDeserializer.class)
                        .withValueDeserializer(StringDeserializer.class)
                        .withoutMetadata())
                .apply("ParseTrade", ParDo.of(new ParseTradeFn()))
                .apply("WindowByMinute", Window.into(
                        FixedWindows.of(Duration.standardSeconds(60))))
                .apply("CountTrades", Combine.globally(Count.<Trade>combineFn()).withoutDefaults())
                .apply("PrintCount", ParDo.of(new DoFn<Long, Void>() {
                    @ProcessElement
                    public void processElement(@Element Long count) {
                        System.out.println("[FIXED WINDOW] Trades en el último minuto: " + count);
                        if (count > 500) {
                            System.out.println("[ALERTA] Volumen anormal detectado: " + count + " trades/min");
                        }
                    }
                }));

        pipeline.run().waitUntilFinish();
    }
}
