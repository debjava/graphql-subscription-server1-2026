package com.ddlab.rnd.controller;
import java.util.UUID;

import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.MutationMapping;
import org.springframework.graphql.data.method.annotation.QueryMapping;
import org.springframework.graphql.data.method.annotation.SubscriptionMapping;
import org.springframework.stereotype.Controller;

import com.ddlab.rnd.model.Announcement;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

@Controller
public class AnnouncementController {

    // Shares each published announcement with active subscribers.
    private final Sinks.Many<Announcement> announcementSink =
            Sinks.many().multicast().onBackpressureBuffer();

    @QueryMapping
    public String getWelcomeMessage() {
        return "Welcome to GraphQL!";
    }

    @MutationMapping
    public Announcement publishAnnouncement(@Argument String message) {

        Announcement announcement = new Announcement(UUID.randomUUID().toString(), message);
        announcementSink.tryEmitNext(announcement);

        return announcement;
    }

    @SubscriptionMapping
    public Flux<Announcement> announcements() {
        return announcementSink.asFlux();
    }
}
