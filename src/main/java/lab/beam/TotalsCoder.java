package lab.beam;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.VarLongCoder;

/** Compact deterministic coder for {@link WindowMetrics.Totals}. */
public final class TotalsCoder extends CustomCoder<WindowMetrics.Totals> {
    private static final TotalsCoder INSTANCE = new TotalsCoder();

    private TotalsCoder() {}

    public static TotalsCoder of() {
        return INSTANCE;
    }

    @Override
    public void encode(WindowMetrics.Totals value, OutputStream outStream) throws IOException {
        VarLongCoder.of().encode(value.count(), outStream);
        VarLongCoder.of().encode(value.cents(), outStream);
        VarLongCoder.of().encode(value.duration(), outStream);
    }

    @Override
    public WindowMetrics.Totals decode(InputStream inStream) throws IOException {
        long count = VarLongCoder.of().decode(inStream);
        long cents = VarLongCoder.of().decode(inStream);
        long duration = VarLongCoder.of().decode(inStream);
        return new WindowMetrics.Totals(count, cents, duration);
    }

    @Override
    public void verifyDeterministic() throws NonDeterministicException {
        VarLongCoder.of().verifyDeterministic();
    }
}
