package com.demo.beam.pipeline;

import com.demo.beam.model.Event;
import com.demo.beam.transforms.ParseEventFn;
import com.demo.beam.transforms.ValidationTransform;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TypeDescriptors;

public class StreamingLogPipeline {

    public static void main(String[] args) {

        Pipeline pipeline = Pipeline.create();

        // 1️⃣ Read logs
        PCollection<String> lines = pipeline.apply(
                "ReadLogs",
                TextIO.read().from("input/logs.txt")
        );

        // 2️⃣ Parse logs → Event
        PCollection<Event> events = lines.apply(
                "ParseEvents",
                ParDo.of(new ParseEventFn())
        );

        // 3️⃣ Validate events
        PCollection<Event> validEvents = events.apply(
                "ValidateEvents",
                ValidationTransform.validateEvents()
        );

        // 4️⃣ Revenue Calculation
        PCollection<Double> prices = validEvents
                .apply("FilterPurchases",
                        Filter.by(e -> "PURCHASE".equals(e.getAction())))
                .apply("ExtractPrice",
                        MapElements.into(TypeDescriptors.doubles())
                                .via(Event::getPrice));

        PCollection<Double> totalRevenue = prices.apply(
                "SumRevenue",
                Sum.doublesGlobally()
        );

        totalRevenue
                .apply("ConvertRevenueToString",
                        MapElements.into(TypeDescriptors.strings())
                                .via(r -> "Total Revenue = " + r))
                .apply("WriteRevenue",
                        TextIO.write()
                                .to("output/revenue")
                                .withSuffix(".txt")
                                .withoutSharding());

        // 5️⃣ Top Product Calculation
        PCollection<KV<String, Long>> productCounts = validEvents
                .apply("FilterPurchasesForProduct",
                        Filter.by(e -> "PURCHASE".equals(e.getAction())))
                .apply("ProductKV",
                        MapElements.into(
                                        TypeDescriptors.kvs(
                                                TypeDescriptors.strings(),
                                                TypeDescriptors.longs()))
                                .via(e -> KV.of(e.getProductId(), 1L)))
                .apply("CountProducts",
                        Count.perKey());

        productCounts
                .apply("FormatProductOutput",
                        MapElements.into(TypeDescriptors.strings())
                                .via(kv -> kv.getKey() + " -> " + kv.getValue()))
                .apply("WriteTopProducts",
                        TextIO.write()
                                .to("output/products")
                                .withSuffix(".txt")
                                .withoutSharding());

        pipeline.run().waitUntilFinish();
    }
}