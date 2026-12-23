package org.sunbird.cb.hubservices.profile.handler;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.MockitoAnnotations;
import org.sunbird.cb.hubservices.cache.RedisCacheMgr;
import org.sunbird.cb.hubservices.serviceimpl.ProfileService;

import com.fasterxml.jackson.databind.ObjectMapper;

class ProfileUpdateConsumerTest {

    @Spy
    private ObjectMapper mapper = new ObjectMapper();

    @Mock
    private ProfileService profileService;

    @Mock
    private RedisCacheMgr redisCacheMgr;

    @InjectMocks
    private ProfileUpdateConsumer consumer;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.initMocks(this);
    }

    private ConsumerRecord<String, String> record(String value) {
        return new ConsumerRecord<>("dev.user.profile.update", 0, 0L, null, value);
    }

    @Test
    void clearsSharedBasicProfileCacheAndRefreshesUser() throws Exception {
        consumer.userProfileUpdateConsumer(record("{\"userId\":\"u-123\"}"));

        verify(redisCacheMgr).deleteSharedKey("user:basicProfile:u-123");
        verify(profileService, timeout(2000)).upsertUserInformation("u-123");
    }

    @Test
    void skipsMessageWithNullUserId() throws Exception {
        // what lms login sends today for a repeat "first" login (KB-16724)
        consumer.userProfileUpdateConsumer(record("{\"userId\":null}"));

        verify(redisCacheMgr, never()).deleteSharedKey(anyString());
        verify(profileService, after(300).never()).upsertUserInformation(any());
    }

    @Test
    void skipsMessageWithoutUserId() throws Exception {
        consumer.userProfileUpdateConsumer(record("{\"foo\":\"bar\"}"));

        verify(redisCacheMgr, never()).deleteSharedKey(anyString());
        verify(profileService, after(300).never()).upsertUserInformation(any());
    }
}
