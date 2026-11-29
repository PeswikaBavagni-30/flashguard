package dev.flashguard.flashsale.sale;

public record Inventory(long saleId, int total, int available, int reserved, int sold) {}
