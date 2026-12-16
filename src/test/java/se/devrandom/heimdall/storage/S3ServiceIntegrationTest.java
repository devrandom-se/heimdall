package se.devrandom.heimdall.storage;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.containers.localstack.LocalStackContainer.Service;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class S3ServiceIntegrationTest {

    private static final String BUCKET_NAME = "test-bucket";
    private static final String ORG_ID = "00D000000000001";
    private static final String REGION = "us-east-1";

    // LocalStack emulates S3 locally. MinIO no longer publishes pullable images.
    @Container
    private static final LocalStackContainer localstack = new LocalStackContainer(
            DockerImageName.parse("localstack/localstack:4.14"))
            .withServices(Service.S3);

    private static String prevAccessKey;
    private static String prevSecretKey;

    @BeforeAll
    static void setUpAll() {
        prevAccessKey = System.getProperty("aws.accessKeyId");
        prevSecretKey = System.getProperty("aws.secretAccessKey");

        System.setProperty("aws.accessKeyId", localstack.getAccessKey());
        System.setProperty("aws.secretAccessKey", localstack.getSecretKey());

        // Create test bucket via raw S3Client pointed at LocalStack
        try (S3Client s3Client = createRawClient()) {
            s3Client.createBucket(CreateBucketRequest.builder().bucket(BUCKET_NAME).build());
        }
    }

    @AfterAll
    static void tearDownAll() {
        restoreProperty("aws.accessKeyId", prevAccessKey);
        restoreProperty("aws.secretAccessKey", prevSecretKey);
    }

    /**
     * Endpoint as a hostname, like a real MinIO/GCS URL. With an IP address the SDK falls back
     * to path-style addressing on its own, so the test would not notice if S3Service stopped
     * forcing it; with a hostname, virtual-hosted style would target "test-bucket.localhost".
     */
    private static String hostnameEndpoint() {
        return "http://localhost:" + localstack.getMappedPort(4566);
    }

    private static void restoreProperty(String key, String previousValue) {
        if (previousValue != null) {
            System.setProperty(key, previousValue);
        } else {
            System.clearProperty(key);
        }
    }

    private static S3Client createRawClient() {
        return S3Client.builder()
                .endpointOverride(localstack.getEndpoint())
                .region(Region.of(REGION))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(localstack.getAccessKey(), localstack.getSecretKey())))
                .forcePathStyle(true)
                .build();
    }

    @Test
    void uploadCsvToS3_writesToCustomEndpointWhenOverridden(@TempDir Path tempDir) throws Exception {
        // Arrange: prepare a CSV file
        Path csvFile = tempDir.resolve("Account.csv");
        String csvContent = "Id,Name,IsDeleted\n001000000000001,Acme Corp,false\n";
        Files.writeString(csvFile, csvContent, StandardCharsets.UTF_8);

        // Endpoint comes through Heimdall's own aws.s3.endpoint setting (AWS_S3_ENDPOINT);
        // credentials come from system properties via the default provider chain
        S3Service s3Service = new S3Service(BUCKET_NAME, REGION, ORG_ID, hostnameEndpoint());

        // Act: upload CSV via S3Service
        String s3Key = s3Service.uploadCsvToS3(csvFile, "Account", false);
        assertNotNull(s3Key);
        assertTrue(s3Key.contains("Account"));

        // Assert: independently verify the object exists and matches in the store
        try (S3Client rawClient = createRawClient()) {
            HeadObjectResponse headResponse = rawClient.headObject(
                    HeadObjectRequest.builder().bucket(BUCKET_NAME).key(s3Key).build());
            assertNotNull(headResponse);
            assertEquals(csvContent.getBytes(StandardCharsets.UTF_8).length, headResponse.contentLength());

            String fetchedContent;
            try (var is = rawClient.getObject(GetObjectRequest.builder().bucket(BUCKET_NAME).key(s3Key).build())) {
                fetchedContent = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))
                        .lines()
                        .collect(Collectors.joining("\n", "", "\n"));
            }
            assertEquals(csvContent, fetchedContent);
        } finally {
            s3Service.close();
        }
    }

    @Test
    void generatePresignedDownloadUrl_usesCustomEndpointWithPathStyle() throws Exception {
        S3Service s3Service = new S3Service(BUCKET_NAME, REGION, ORG_ID, hostnameEndpoint());
        try {
            String checksum = "abc123";
            String key = s3Service.buildContentVersionS3KeyByChecksum(checksum, "txt");
            try (S3Client rawClient = createRawClient()) {
                rawClient.putObject(PutObjectRequest.builder().bucket(BUCKET_NAME).key(key).build(),
                        RequestBody.fromString("presigned content", StandardCharsets.UTF_8));
            }

            String url = s3Service.generatePresignedDownloadUrl(checksum, "txt", Duration.ofMinutes(5));

            assertNotNull(url);
            assertTrue(url.startsWith(hostnameEndpoint() + "/" + BUCKET_NAME + "/"),
                    "Expected path-style URL on the custom endpoint, got: " + url);
            try (HttpClient httpClient = HttpClient.newHttpClient()) {
                HttpResponse<String> response = httpClient.send(
                        HttpRequest.newBuilder(URI.create(url)).build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(200, response.statusCode(), response.body());
                assertEquals("presigned content", response.body());
            }
        } finally {
            s3Service.close();
        }
    }
}
