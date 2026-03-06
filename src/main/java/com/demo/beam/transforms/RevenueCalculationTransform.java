package com.demo.beam.transforms;

import com.demo.beam.model.Event;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.values.TypeDescriptors;

public class RevenueCalculationTransform {

    // Filter only PURCHASE events
    public static Filter<Event> filterPurchases() {
        return Filter.by(event -> "PURCHASE".equals(event.getAction()));
    }

    // Extract price from event
    public static MapElements<Event, Double> extractPrice() {
        return MapElements.into(TypeDescriptors.doubles())
                .via(Event::getPrice);
    }

    // Sum all prices
    public static org.apache.beam.sdk.transforms.PTransform<?, ?> calculateRevenue() {
        return Sum.doublesGlobally();
    }
}