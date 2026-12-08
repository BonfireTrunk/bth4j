package today.bonfire.oss.bth4j;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class FailuresTest {

    @Test
    void abbreviateKeepsTextUpToTheLimitAndCutsLongerTextToTheLimitWithAnEllipsis() {
        assertThat(Failures.abbreviate("", 5)).isEmpty();
        assertThat(Failures.abbreviate("abcde", 5)).isEqualTo("abcde");
        assertThat(Failures.abbreviate("abcdef", 5)).isEqualTo("ab...");
    }

    @Test
    void aLongMessageIsStoredCutTo2048CharactersAndAMissingOneAsEmpty() {
        var at = Instant.parse("2026-06-01T12:00:00Z");
        var longMessage = Failures.info(FailureDetail.FULL, 1, at, new IllegalStateException("x".repeat(5000)));
        assertThat(longMessage.message()).hasSize(2048).endsWith("...");

        var noMessage = Failures.info(FailureDetail.FULL, 1, at, new IllegalStateException());
        assertThat(noMessage.message()).isEmpty();
        assertThat(noMessage.stack()).startsWith(IllegalStateException.class.getName());
    }
}
