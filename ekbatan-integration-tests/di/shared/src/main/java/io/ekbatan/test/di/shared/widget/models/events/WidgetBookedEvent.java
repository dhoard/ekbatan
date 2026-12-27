package io.ekbatan.test.di.shared.widget.models.events;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.ekbatan.core.domain.Id;
import io.ekbatan.core.domain.ModelEvent;
import io.ekbatan.test.di.shared.widget.models.Widget;
import java.time.OffsetDateTime;

/** A widget booked for a time on the customer's own clock, kept with its offset. */
public class WidgetBookedEvent extends ModelEvent<Widget> {
    public final String name;
    public final OffsetDateTime pickupAt;

    public WidgetBookedEvent(Id<Widget> widgetId, String name, OffsetDateTime pickupAt) {
        super(widgetId.getValue().toString(), Widget.class);
        this.name = name;
        this.pickupAt = pickupAt;
    }

    @JsonCreator
    WidgetBookedEvent(
            @JsonProperty("modelId") String modelId,
            @JsonProperty("modelName") String modelName,
            @JsonProperty("name") String name,
            @JsonProperty("pickupAt") OffsetDateTime pickupAt) {
        super(modelId, Widget.class);
        this.name = name;
        this.pickupAt = pickupAt;
    }
}
