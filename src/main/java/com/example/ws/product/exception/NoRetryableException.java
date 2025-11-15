package com.example.ws.product.exception;

public class NoRetryableException extends RuntimeException{

    public NoRetryableException(String message){
        super(message);
    }

    public NoRetryableException(String message,Throwable cause){
        super(message,cause);
    }
}
