package dev.fraud.stream;

import static dev.fraud.stream.Records.*;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import com.google.protobuf.MessageLite;
import com.google.protobuf.Timestamp;
import features.v3.Features;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import payments.v1.Events;

public final class Wire {
  public static final long SECOND = 1_000_000L,
      MINUTE = 60 * SECOND,
      HOUR = 60 * MINUTE,
      DAY = 24 * HOUR;
  public static final long[] WINDOWS = new long[Contract.WINDOW_SECONDS.length];
  public static final long HORIZON = DAY, RETENTION;
  public static final List<FieldDescriptor> CUSTOMER =
          Features.CustomerValues.getDescriptor().getFields(),
      METHOD = Features.MethodValues.getDescriptor().getFields();

  static {
    for (int i = 0; i < WINDOWS.length; i++) WINDOWS[i] = Contract.WINDOW_SECONDS[i] * SECOND;
    RETENTION = WINDOWS[WINDOWS.length - 1] + HORIZON;
  }

  private static final ThreadLocal<MessageDigest> SHA =
      ThreadLocal.withInitial(
          () -> {
            try {
              return MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
              throw new IllegalStateException(e);
            }
          });

  private Wire() {}

  public static List<FieldDescriptor> fields(String view) {
    return view.equals("customer") ? CUSTOMER : METHOD;
  }

  public static byte[] deterministic(MessageLite message) {
    byte[] bytes = new byte[message.getSerializedSize()];
    CodedOutputStream out = CodedOutputStream.newInstance(bytes);
    out.useDeterministicSerialization();
    try {
      message.writeTo(out);
      out.checkNoSpaceLeft();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
    return bytes;
  }

  public static String hash(byte[] bytes) {
    return HexFormat.of().formatHex(SHA.get().digest(bytes));
  }

  public static String compound(String... parts) {
    StringBuilder key = new StringBuilder();
    for (String part : parts)
      key.append(part.getBytes(StandardCharsets.UTF_8).length).append(':').append(part);
    return key.toString();
  }

  public static long micros(Timestamp stamp) {
    if (stamp.getSeconds() < -62135596800L
        || stamp.getSeconds() > 253402300799L
        || stamp.getNanos() < 0
        || stamp.getNanos() > 999999999) throw new IllegalArgumentException("invalid timestamp");
    return stamp.getSeconds() * SECOND + stamp.getNanos() / 1000;
  }

  public static Timestamp timestamp(long micros) {
    return Timestamp.newBuilder()
        .setSeconds(Math.floorDiv(micros, SECOND))
        .setNanos((int) Math.floorMod(micros, SECOND) * 1000)
        .build();
  }

  public static Event event(Events.PaymentEvent event) {
    if (event.getEventId().isEmpty()
        || event.getIntegrationId().isEmpty()
        || event.getPaymentId().isEmpty()
        || !event.hasRecordedAt()
        || !event.hasOccurredAt()) throw new IllegalArgumentException("invalid payment event");
    Event result = new Event();
    result.eventId = event.getEventId();
    result.integration = event.getIntegrationId();
    result.payment = event.getPaymentId();
    result.availableAt = micros(event.getRecordedAt());
    switch (event.getPayloadCase()) {
      case ATTEMPT_STARTED -> {
        Events.AttemptStarted body = event.getAttemptStarted();
        result.kind = Kind.START;
        result.attempt = body.getAttemptId();
        result.customer = body.getContext().getCustomer().getCustomerId();
        result.merchant = body.getContext().getMerchant().getMerchantId();
        result.method = body.getSignals().getPaymentMethod().getFingerprint();
        result.device =
            body.getSignals().hasDeviceFingerprint()
                ? body.getSignals().getDeviceFingerprint()
                : null;
        result.amount = body.getContext().getSnapshot().getTotal().getMinorUnits();
        result.attemptTime =
            body.getSignals().hasAttemptedAt()
                ? micros(body.getSignals().getAttemptedAt())
                : micros(event.getOccurredAt());
      }
      case ATTEMPT_DECLINED -> {
        result.kind = Kind.DECLINE;
        result.attempt = event.getAttemptDeclined().getAttemptId();
        result.risk =
            event.getAttemptDeclined().getSource() == Events.DeclineSource.DECLINE_SOURCE_RISK;
      }
      case PAYMENT_SUCCEEDED -> {
        result.kind = Kind.SUCCESS;
        result.attempt = event.getPaymentSucceeded().getAttemptId();
      }
      default -> {
        return null;
      }
    }
    return valid(result);
  }

  public static Event valid(Event event) {
    if (event.attempt == null || event.attempt.isEmpty())
      throw new IllegalArgumentException("missing attempt identity");
    if (event.kind == Kind.START
        && (event.customer == null
            || event.customer.isEmpty()
            || event.method == null
            || event.method.isEmpty()
            || event.merchant == null
            || event.merchant.isEmpty()
            || (event.device != null && event.device.isEmpty())
            || event.amount < 0)) throw new IllegalArgumentException("invalid attempt context");
    return event;
  }

  public static Reject rejection(String kind, String message, String eventId, Reject origin) {
    Reject reject = new Reject();
    reject.kind = kind;
    reject.message = message;
    reject.eventId = eventId;
    if (origin != null) {
      reject.raw = origin.raw;
      reject.topic = origin.topic;
      reject.partition = origin.partition;
      reject.offset = origin.offset;
      reject.timestamp = origin.timestamp;
    }
    return reject;
  }

  public static Output reject(Reject reject) {
    Output result =
        new Output(
            reject.eventId == null || reject.eventId.isEmpty()
                ? null
                : reject.eventId.getBytes(StandardCharsets.UTF_8),
            reject.raw);
    String message = reject.message.substring(0, Math.min(reject.message.length(), 200));
    result.headerNames =
        new String[] {
          "x-reject-class",
          "x-reject-message",
          "x-source-topic",
          "x-source-partition",
          "x-source-offset",
          "x-source-timestamp"
        };
    result.headerValues =
        new byte[][] {
          reject.kind.getBytes(StandardCharsets.UTF_8),
          message.getBytes(StandardCharsets.US_ASCII),
          String.valueOf(reject.topic).getBytes(StandardCharsets.UTF_8),
          Integer.toString(reject.partition).getBytes(StandardCharsets.US_ASCII),
          Long.toString(reject.offset).getBytes(StandardCharsets.US_ASCII),
          Long.toString(reject.timestamp).getBytes(StandardCharsets.US_ASCII)
        };
    return result;
  }

  public static Features.SnapshotUpdate update(Snapshot snapshot, String run) {
    Features.WindowCoverage.Builder coverage = Features.WindowCoverage.newBuilder();
    List<FieldDescriptor> windows = Features.WindowCoverage.getDescriptor().getFields();
    for (int i = 0; i < windows.size(); i++)
      coverage.setField(
          windows.get(i),
          Features.Coverage.forNumber(snapshot.coverage[i].equals("complete") ? 2 : 1)
              .getValueDescriptor());
    Message.Builder values =
        snapshot.view.equals("customer")
            ? Features.CustomerValues.newBuilder()
            : Features.MethodValues.newBuilder();
    List<FieldDescriptor> fields = fields(snapshot.view);
    for (int i = 0; i < fields.size(); i++) {
      Double value = snapshot.values[i];
      if (value == null) continue;
      FieldDescriptor field = fields.get(i);
      values.setField(
          field,
          field.getJavaType() == FieldDescriptor.JavaType.DOUBLE
              ? (Object) value
              : (Object) value.longValue());
    }
    Features.SnapshotUpdate.Builder update =
        Features.SnapshotUpdate.newBuilder()
            .setDefinition(
                Features.DefinitionIdentity.newBuilder()
                    .setVersion(Contract.ID)
                    .setSha256(Contract.SHA256))
            .setRunId(run)
            .setViewValue(snapshot.view.equals("customer") ? 1 : 2)
            .setIntegrationId(snapshot.integration)
            .setEntityId(snapshot.entity)
            .setRevision(snapshot.revision)
            .setAnchor(timestamp(snapshot.anchor))
            .setCoverage(coverage);
    if (snapshot.view.equals("customer"))
      update.setCustomer((Features.CustomerValues) values.build());
    else update.setMethod((Features.MethodValues) values.build());
    return update.build();
  }

  public static byte[] key(Snapshot snapshot) {
    return (snapshot.integration + "/" + snapshot.view + "/" + snapshot.entity)
        .getBytes(StandardCharsets.UTF_8);
  }
}
