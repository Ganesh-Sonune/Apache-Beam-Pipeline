package com.demo.beam.transforms;

import com.demo.beam.model.Event;
import org.apache.beam.sdk.transforms.Filter;

public class ValidationTransform {

    public static Filter<Event> validateEvents() {

        return Filter.by(event ->

                event.getUserId() != null &&
                        !event.getUserId().isEmpty() &&

                        event.getProductId() != null &&
                        !event.getProductId().isEmpty() &&

                        event.getAction() != null &&
                        !event.getAction().isEmpty() &&

                        event.getPrice() != null &&
                        event.getPrice() >= 0
        );
    }
}