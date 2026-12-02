package dev.fraud.stream;

public final class Contract {
  public static final String ID = "fraud-snapshot-v3";
  public static final String SHA256 =
      "781b58b4f7ea4f2e1d1dabb95c9717ac62d56c5352caec1e4a5934e2e0af7d2d";
  public static final String[] WINDOW_NAMES = {"5m", "1h", "24h", "7d", "30d"};
  public static final long[] WINDOW_SECONDS = {300L, 3600L, 86400L, 604800L, 2592000L};

  private Contract() {}
}
