package com.demo.beam.model;

import java.io.Serializable;

public class Event implements Serializable {

    private String timestamp;
    private String userId;
    private String action;
    private String productId;
    private Double price;
    private String city;

    public Event() {}

    public Event(String timestamp, String userId, String action,
                 String productId, Double price, String city) {
        this.timestamp = timestamp;
        this.userId = userId;
        this.action = action;
        this.productId = productId;
        this.price = price;
        this.city = city;
    }

    public String getTimestamp() {
        return timestamp;
    }

    public String getUserId() {
        return userId;
    }

    public String getAction() {
        return action;
    }

    public String getProductId() {
        return productId;
    }

    public Double getPrice() {
        return price;
    }

    public String getCity() {
        return city;
    }

    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public void setAction(String action) {
        this.action = action;
    }

    public void setProductId(String productId) {
        this.productId = productId;
    }

    public void setPrice(Double price) {
        this.price = price;
    }

    public void setCity(String city) {
        this.city = city;
    }

    @Override
    public String toString() {
        return "Event{" +
                "timestamp='" + timestamp + '\'' +
                ", userId='" + userId + '\'' +
                ", action='" + action + '\'' +
                ", productId='" + productId + '\'' +
                ", price=" + price +
                ", city='" + city + '\'' +
                '}';
    }
}