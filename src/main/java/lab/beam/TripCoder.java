package lab.beam;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.coders.VarLongCoder;

/**
 * Compact deterministic Beam coder for {@link Trip}, replacing Java serialization
 * overhead with explicit field encoding (zero reflection).
 */
public final class TripCoder extends CustomCoder<Trip> {
    private static final TripCoder INSTANCE = new TripCoder();

    private TripCoder() {}

    public static TripCoder of() {
        return INSTANCE;
    }

    @Override
    public void encode(Trip value, OutputStream outStream) throws IOException {
        StringUtf8Coder.of().encode(value.id(), outStream);
        VarLongCoder.of().encode(value.pickup(), outStream);
        VarLongCoder.of().encode(value.dropoff(), outStream);
        VarIntCoder.of().encode(value.zone(), outStream);
        VarLongCoder.of().encode(value.cents(), outStream);
    }

    @Override
    public Trip decode(InputStream inStream) throws IOException {
        String id = StringUtf8Coder.of().decode(inStream);
        long pickup = VarLongCoder.of().decode(inStream);
        long dropoff = VarLongCoder.of().decode(inStream);
        int zone = VarIntCoder.of().decode(inStream);
        long cents = VarLongCoder.of().decode(inStream);
        return new Trip(id, pickup, dropoff, zone, cents);
    }

    @Override
    public void verifyDeterministic() throws NonDeterministicException {
        StringUtf8Coder.of().verifyDeterministic();
        VarLongCoder.of().verifyDeterministic();
        VarIntCoder.of().verifyDeterministic();
    }
}
