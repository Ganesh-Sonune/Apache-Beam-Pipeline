package com.demo.beam.transforms;

import com.demo.beam.model.Event;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.beam.sdk.transforms.PTransform;

public class TopProductTransform {

    // Convert Event → KV<ProductId,1>
    public static MapElements<Event, KV<String, Integer>> toProductKV() {

        return MapElements.into(
                TypeDescriptors.kvs(
                        TypeDescriptors.strings(),
                        TypeDescriptors.integers()
                )
        ).via(event -> KV.of(event.getProductId(), 1));
    }

    // Count purchases per product
    public static PTransform<?, ?> countPerProduct() {
        return Count.perKey();
    }
}