package io.carml.logicalview.duckdb;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

class DuckDbValueNormalizerTest {

    @Test
    void givenJavaSqlTimestamp_whenNormalize_thenReturnsLocalDateTime() {
        var sqlTs = Timestamp.valueOf("2009-10-10 12:12:22");

        var normalized = DuckDbValueNormalizer.normalize(sqlTs);

        assertThat(normalized).isEqualTo(LocalDateTime.of(2009, 10, 10, 12, 12, 22));
    }

    @Test
    void givenJavaSqlTimestamp_whenNormalizeAndStringified_thenIsoDateTimeForm() {
        // Regression: java.sql.Timestamp.toString() returns "2009-10-10 12:12:22.0" which is NOT
        // a valid xsd:dateTime lexical form. After normalization the value is a TemporalAccessor
        // whose toString() honours ISO-8601.
        var sqlTs = Timestamp.valueOf("2009-10-10 12:12:22");

        var normalized = (LocalDateTime) DuckDbValueNormalizer.normalize(sqlTs);

        assertThat(normalized).hasToString("2009-10-10T12:12:22");
    }

    @Test
    void givenJavaSqlDate_whenNormalize_thenReturnsLocalDate() {
        var sqlDate = Date.valueOf("1981-10-10");

        var normalized = DuckDbValueNormalizer.normalize(sqlDate);

        assertThat(normalized).isEqualTo(LocalDate.of(1981, 10, 10));
    }

    @Test
    void givenJavaSqlTime_whenNormalize_thenReturnsLocalTime() {
        var sqlTime = Time.valueOf("12:12:22");

        var normalized = DuckDbValueNormalizer.normalize(sqlTime);

        assertThat(normalized).isEqualTo(LocalTime.of(12, 12, 22));
    }

    @Test
    void givenLocalDate_whenNormalize_thenPassThrough() {
        var localDate = LocalDate.of(1981, 10, 10);

        var normalized = DuckDbValueNormalizer.normalize(localDate);

        assertThat(normalized).isSameAs(localDate);
    }

    @Test
    void givenLocalDateTime_whenNormalize_thenPassThrough() {
        var localDateTime = LocalDateTime.of(2009, 10, 10, 12, 12, 22);

        var normalized = DuckDbValueNormalizer.normalize(localDateTime);

        assertThat(normalized).isSameAs(localDateTime);
    }

    @Test
    void givenOffsetDateTime_whenNormalize_thenPassThrough() {
        var offsetDateTime = OffsetDateTime.of(2009, 10, 10, 12, 12, 22, 0, ZoneOffset.UTC);

        var normalized = DuckDbValueNormalizer.normalize(offsetDateTime);

        assertThat(normalized).isSameAs(offsetDateTime);
    }

    @Test
    void givenString_whenNormalize_thenPassThrough() {
        var string = "Monica";

        var normalized = DuckDbValueNormalizer.normalize(string);

        assertThat(normalized).isSameAs(string);
    }

    @Test
    void givenBigDecimal_whenNormalize_thenPassThrough() {
        var decimal = new BigDecimal("80.25");

        var normalized = DuckDbValueNormalizer.normalize(decimal);

        assertThat(normalized).isSameAs(decimal);
    }

    @Test
    void givenNull_whenNormalize_thenReturnsNull() {
        var normalized = DuckDbValueNormalizer.normalize(null);

        assertThat(normalized).isNull();
    }
}
