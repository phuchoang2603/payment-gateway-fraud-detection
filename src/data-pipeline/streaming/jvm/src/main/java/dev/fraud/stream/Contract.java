package dev.fraud.stream;

public final class Contract {
  public static final String ID = "fraud-snapshot-v3";
  public static final String SHA256 =
      "0dd908e031f3ccc015cf9b278ff215859a887fa863def3c6c1f0560a8a04bd8d";
  public static final String[] WINDOW_NAMES = {"5m", "1h", "24h", "7d", "30d"};
  public static final long[] WINDOW_SECONDS = {300L, 3600L, 86400L, 604800L, 2592000L};

  private Contract() {}
}
