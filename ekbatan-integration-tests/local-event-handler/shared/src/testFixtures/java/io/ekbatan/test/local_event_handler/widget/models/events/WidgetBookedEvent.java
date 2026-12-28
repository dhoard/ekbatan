package io.ekbatan.test.local_event_handler.widget.models.events;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.ekbatan.core.domain.ModelEvent;
import io.ekbatan.test.local_event_handler.widget.models.Widget;
import java.time.OffsetDateTime;

/** A widget booked for a time on the customer's own clock, kept with its offset. */
public class WidgetBookedEvent extends ModelEvent<Widget> {

    public final OffsetDateTime pickupAt;

    public WidgetBookedEvent(String widgetId, OffsetDateTime pickupAt) {
        super(widgetId, Widget.class);
        this.pickupAt = pickupAt;
    }

    @JsonCreator
    WidgetBookedEvent(
            @JsonProperty("modelId") String modelId,
            @JsonProperty("modelName") String modelName,
            @JsonProperty("pickupAt") OffsetDateTime pickupAt) {
        super(modelId, Widget.class);
        this.pickupAt = pickupAt;
    }
}
