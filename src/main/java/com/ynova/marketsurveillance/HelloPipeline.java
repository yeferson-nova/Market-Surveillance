package com.ynova.marketsurveillance;

import java.util.Arrays;
import java.util.List;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.values.TypeDescriptors;


public class HelloPipeline {

    public static void main(String[] args) {


        var options = PipelineOptionsFactory.fromArgs(args).create();

        Pipeline pipeline = Pipeline.create(options);

        List<String> symbols = Arrays.asList("btcusdt", "ethusdt", "solusdt", "bnbusdt");
        pipeline
                .apply("LoadSymbols", Create.of(symbols))

                .apply("UpperCase", MapElements
                        .via(new SimpleFunction<String, String>() {
                            @Override
                            public String apply(String symbol) {
                                return symbol.toUpperCase();
                            }
                        }))
                .apply("PrintSymbols", MapElements
                        .into(TypeDescriptors.voids())
                        .via((String symbol) -> {
                            System.out.println("[Market Surveillance] Symbol activo: " + symbol);
                            return null;
                        }));

        pipeline.run().waitUntilFinish();
    }
}