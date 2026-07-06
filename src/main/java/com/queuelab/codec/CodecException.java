package com.queuelab.codec;

/** Thrown when a {@link JsonCodec} cannot serialize or deserialize a value. */
public final class CodecException extends RuntimeException {

  public CodecException(String message, Throwable cause) {
    super(message, cause);
  }
}
