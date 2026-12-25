package lab.beam;

import java.io.Serializable;

/** Canonical taxi record: event time is pickup time in epoch milliseconds. */
public record Trip(String id, long pickup, long dropoff, int zone, long cents)
        implements Serializable {
    public static Trip parse(String line) {
        String[] fields = line.split(",", -1);
        if (fields.length != 5 || !fields[0].matches("[A-Za-z0-9_-]{1,128}")) {
            throw new IllegalArgumentException("invalid fields or id");
        }
        Trip trip = new Trip(fields[0], Long.parseLong(fields[1]), Long.parseLong(fields[2]),
                Integer.parseInt(fields[3]), Long.parseLong(fields[4]));
        if (trip.pickup < 0 || trip.pickup > 4102444800000L || trip.dropoff <= trip.pickup
                || trip.dropoff - trip.pickup > 86400000L || trip.zone < 1 || trip.zone > 265
                || trip.cents < 0 || trip.cents > 10000000L) {
            throw new IllegalArgumentException("trip outside accepted bounds");
        }
        return trip;
    }

    public String encode() {
        return id + "," + pickup + "," + dropoff + "," + zone + "," + cents;
    }

    public Trip shift(long delta, String newId) {
        return new Trip(newId, pickup + delta, dropoff + delta, zone, cents);
    }
}
