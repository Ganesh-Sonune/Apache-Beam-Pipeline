package com.demo.beam.transforms;

import com.demo.beam.model.Event;
import org.apache.beam.sdk.transforms.DoFn;

public class ParseEventFn extends DoFn<String, Event> {

    @ProcessElement
    public void processElement(ProcessContext context) {

        String line = context.element();

        try {

            String[] fields = line.split(",");

            Event event = new Event(
                    fields[0],                 // timestamp
                    fields[1],                 // userId
                    fields[2],                 // action
                    fields[3],                 // productId
                    Double.parseDouble(fields[4]), // price
                    fields[5]                  // city
            );

            context.output(event);

        } catch (Exception e) {

            System.out.println("Invalid record: " + line);

        }
    }
}