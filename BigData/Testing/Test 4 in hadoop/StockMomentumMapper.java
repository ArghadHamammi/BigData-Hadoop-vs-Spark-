package org.example;
import java.io.IOException;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Mapper;
public class StockMomentumMapper extends Mapper<LongWritable, Text, Text, Text> {

    private boolean isHeader = true;

    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();
        String[] fields = line.split(",");

        // تجاهل السطر الأول (Header)
        if (isHeader) {
            isHeader = false;
            return;
        }

        if (fields.length > 5) {
            try {
                // استخراج القيم
                String datetime = fields[0];
                double open = Double.parseDouble(fields[1]);
                double high = Double.parseDouble(fields[2]);
                double low = Double.parseDouble(fields[3]);
                double close = Double.parseDouble(fields[4]);

                // حساب الزخم السعري (Momentum)
                double momentum = (close - low) * (high - open);

                // إخراج البيانات إلى Reducer
                context.write(new Text(datetime), new Text(String.valueOf(momentum)));

            } catch (NumberFormatException e) {
                System.err.println("Invalid record: " + line);
            }
        }
    }
}
