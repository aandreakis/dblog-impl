package io.github.aandreakis.dblog.boot;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.ExitCodeGenerator;
import org.springframework.context.support.GenericApplicationContext;

class DbLogImplApplicationExitCodeTests {
  @Test
  void propagatesNonZeroExitCodeToExitHandler() {
    List<Integer> exitCodes = new ArrayList<>();

    int exitCode =
        DbLogImplApplication.run(
            new String[] {"--dblog.boot-mode=runtime"},
            args -> contextWithExitCode(7),
            exitCodes::add);

    assertThat(exitCode).isEqualTo(7);
    assertThat(exitCodes).containsExactly(7);
  }

  @Test
  void doesNotInvokeExitHandlerWhenExitCodeIsZero() {
    List<Integer> exitCodes = new ArrayList<>();

    int exitCode =
        DbLogImplApplication.run(
            new String[] {"--dblog.boot-mode=runtime"},
            args -> contextWithExitCode(0),
            exitCodes::add);

    assertThat(exitCode).isZero();
    assertThat(exitCodes).isEmpty();
  }

  @Test
  void rejectsNullExitHandlerAndPropagatesStartupExceptions() {
    assertThatThrownBy(
            () ->
                DbLogImplApplication.run(
                    new String[0], args -> contextWithExitCode(0), null))
        .isInstanceOf(NullPointerException.class);

    List<Integer> exitCodes = new ArrayList<>();
    assertThatThrownBy(
            () ->
                DbLogImplApplication.run(
                    new String[0],
                    args -> {
                      throw new IllegalStateException("boot failed");
                    },
                    exitCodes::add))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("boot failed");
    assertThat(exitCodes).isEmpty();
  }

  private static GenericApplicationContext contextWithExitCode(int code) {
    GenericApplicationContext context = new GenericApplicationContext();
    if (code != 0) {
      context.registerBean(ExitCodeGenerator.class, () -> () -> code);
    }
    context.refresh();
    return context;
  }
}
