package dev.fraud.stream;

public final class Contract {
  public static final String ID = "fraud-snapshot-v3";
  public static final String SHA256 =
      "a4a1fa2fbc820b0d24c5ec36cdab3b783aac4a530d3d4bf512856487cd7a115c";
  public static final String[] WINDOW_NAMES = {"5m", "1h", "24h", "7d", "30d"};
  public static final long[] WINDOW_SECONDS = {300L, 3600L, 86400L, 604800L, 2592000L};

  private Contract() {}
}
