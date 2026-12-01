package dev.fraud.stream;

public final class Records {
  private Records() {}

  public enum Kind {
    START,
    DECLINE,
    SUCCESS
  }

  public static class Event {
    public String eventId, integration, payment, attempt, customer, method, merchant, device;
    public Kind kind;
    public long availableAt, attemptTime, amount;
    public boolean risk;
    public Reject reject, origin;

    public Event() {}

    public String attemptKey() {
      return Wire.compound(integration, payment, attempt);
    }

    public String digest() {
      return Wire.hash(
          Wire.compound(
                  String.valueOf(kind),
                  integration,
                  payment,
                  attempt,
                  String.valueOf(customer),
                  String.valueOf(method),
                  String.valueOf(merchant),
                  String.valueOf(device),
                  Long.toString(attemptTime),
                  Long.toString(amount),
                  Boolean.toString(risk))
              .getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
  }

  public static class Reject {
    public String kind, message, eventId, topic;
    public byte[] raw;
    public int partition;
    public long offset, timestamp;

    public Reject() {}
  }

  public static class Contribution {
    public Kind kind;
    public String attemptKey, eventId, integration, customer, method, merchant, device;
    public long availableAt, attemptTime, amount;
    public boolean risk;

    public Contribution() {}
  }

  public static class Entry {
    public String customer, method, merchant, device;
    public long attemptTime, amount;
    public Kind outcome;
    public boolean risk;

    public Entry() {}
  }

  public static class Notice {
    public String kind, eventId;

    public Notice() {}

    public Notice(String kind, String eventId) {
      this.kind = kind;
      this.eventId = eventId;
    }
  }

  public static class Snapshot {
    public String view, integration, entity;
    public long revision, anchor;
    public String[] coverage;
    public Double[] values;

    public Snapshot() {}
  }

  public static class Output {
    public byte[] key, value;
    public String[] headerNames;
    public byte[][] headerValues;

    public Output() {}

    public Output(byte[] key, byte[] value) {
      this.key = key;
      this.value = value;
    }
  }
}
