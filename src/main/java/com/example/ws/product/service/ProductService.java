package com.example.ws.product.service;

import com.example.ws.product.controller.CreateProductResModel;

public interface ProductService {

    String createProduct(CreateProductResModel product) throws Exception;
}
