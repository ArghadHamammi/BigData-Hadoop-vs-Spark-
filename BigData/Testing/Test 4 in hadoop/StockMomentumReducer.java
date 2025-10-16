package org.example;
import java.io.IOException;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class StockMomentumReducer extends Reducer<Text, Text, Text, Text> {

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
        double totalMomentum = 0.0;
        int count = 0;

        for (Text value : values) {
            try {
                double momentum = Double.parseDouble(value.toString());
                totalMomentum += momentum;
                count++;
            } catch (NumberFormatException e) {
                System.err.println("Invalid value: " + value.toString());
            }
        }

        if (count > 0) {
            double averageMomentum = totalMomentum / count;
            context.write(key, new Text(String.valueOf(averageMomentum)));
        }
    }
}
