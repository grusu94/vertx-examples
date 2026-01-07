package com.kafka.producer.codec;

import com.kafka.producer.model.User;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.eventbus.MessageCodec;

public class UserCodec implements MessageCodec<User, User> {

    @Override
    public void encodeToWire(Buffer buffer, User o) {}

    @Override
    public User decodeFromWire(int i, Buffer buffer) {
        return null;
    }

    @Override
    public User transform(User user) {
        return user;
    }

    @Override
    public String name() {
        return this.getClass().getName() + "Codec";
    }

    @Override
    public byte systemCodecID() {
        return -1;
    }
}