{#
  Business glossary: one definition per term, shared by every consumer.
  Each block named glossary_<term> appears on the published glossary, and a
  column description can reuse a term with {{ doc('glossary_<term>') }}
  instead of rewording it.
#}

{% docs glossary_ride %}
One trip on a bike, from undocking at a start station to docking at an end station, identified by `ride_id`. Rides of 24 hours or more, rides with zero or negative duration and rides without start coordinates are rejected and kept separately (see *rejected ride*).
{% enddocs %}

{% docs glossary_rider_type %}
How the rider paid. **Member**: a rider with a Citi Bike membership. **Casual**: a rider paying per ride or with a day pass. Stored as `member` and `casual`.
{% enddocs %}

{% docs glossary_bike_type %}
The kind of bike used: `classic_bike` (pedal), `electric_bike` (pedal-assist) or `docked_bike` (a label that appears in some older source files).
{% enddocs %}

{% docs glossary_station %}
A physical docking station, identified by `station_id`. Its city comes from the ID format: `JC` is Jersey City, `HB` is Hoboken, numeric IDs are New York City.
{% enddocs %}

{% docs glossary_station_version %}
One version of a station's details in its history, identified by `station_key`. A station gets a new version when its name changes. Rides join to stations on `station_key`; joining on `station_id` alone would count rides more than once.
{% enddocs %}

{% docs glossary_departure %}
A ride starting at a station, counted in the hour it started (New York local time).
{% enddocs %}

{% docs glossary_arrival %}
A ride ending at a station, counted in the hour it ended (New York local time).
{% enddocs %}

{% docs glossary_net_flow %}
Departures minus arrivals for a station and period. **Positive means the station lost bikes; negative means it gained bikes.** The same sign is used in every report and in the chat agent.
{% enddocs %}

{% docs glossary_typical_demand %}
The usual number of departures and arrivals at a station for a given weekday and hour, averaged over all history. Hours with no rides count as zero. `sample_size` is the number of dates behind each value; fewer than 10 means the baseline is unreliable.
{% enddocs %}

{% docs glossary_ride_distance %}
The straight-line distance between a ride's start and end coordinates, in kilometres. It is not the route ridden, and it is empty when end coordinates are missing.
{% enddocs %}

{% docs glossary_weather_condition %}
The weather in the hour a ride started, from Open-Meteo for one point covering the area. `weather_code` is the WMO code (for example 61 is slight rain); `weather_group` is a broad category such as Clear, Rain or Snow.
{% enddocs %}

{% docs glossary_daylight %}
A ride counts as a daylight ride when it started in an hour that Open-Meteo marks as daytime.
{% enddocs %}

{% docs glossary_rejected_ride %}
A ride that failed validation. It is kept in `silver_trips_rejected` with a `rejection_reason` instead of being deleted, and is left out of all reports.
{% enddocs %}

{% docs glossary_unresolved_station %}
A ride whose start or end station ID is missing and couldn't be filled in safely, because its station name matches no known ID or several. These rides are left out of `fact_trips` and every report.
{% enddocs %}

{% docs glossary_coverage %}
The range of ride dates loaded, from the first to the last ride in `fact_trips`. Questions about dates outside it can't be answered.
{% enddocs %}
