<?php

declare(strict_types=1);

namespace CrazyGoat\TiKV\Tests\Unit\Tls;

use CrazyGoat\TiKV\Client\Exception\InvalidArgumentException;
use CrazyGoat\TiKV\Client\Tls\TlsConfigBuilder;
use PHPUnit\Framework\TestCase;

class TlsConfigBuilderTest extends TestCase
{
    private string $tempDir;

    private ?string $outsideDir = null;

    /** Issue #688: the single message a mixed client certificate/key pair raises. */
    private const MIXED_CLIENT_PAIR_MESSAGE = 'TLS client certificate and key must be given in the same form, '
        . 'both file paths or both inline PEM; got %s for the certificate and %s for the key';

    protected function setUp(): void
    {
        $this->tempDir = sys_get_temp_dir() . '/tikv-test-' . bin2hex(random_bytes(8));
        mkdir($this->tempDir, 0o777, true);
    }

    protected function tearDown(): void
    {
        if (is_dir($this->tempDir)) {
            $this->removeTree($this->tempDir);
        }

        if ($this->outsideDir !== null && is_dir($this->outsideDir)) {
            $this->removeTree($this->outsideDir);
        }
    }

    // ========================================================================
    // Backward compatibility: withCaCert() / withClientCert() guessing
    // ========================================================================

    public function testWithCaCertFromFile(): void
    {
        $certContent = '-----BEGIN CERTIFICATE-----\ntest-ca-cert-content\n-----END CERTIFICATE-----';
        $certPath = $this->tempDir . '/ca.crt';
        file_put_contents($certPath, $certContent);

        $config = (new TlsConfigBuilder())
            ->withCaCert($certPath)
            ->build();

        $this->assertSame($certContent, $config->caCert);
    }

    public function testWithCaCertFromContent(): void
    {
        $certContent = '-----BEGIN CERTIFICATE-----\ninline-ca-cert-content\n-----END CERTIFICATE-----';

        $config = (new TlsConfigBuilder())
            ->withCaCert($certContent)
            ->build();

        $this->assertSame($certContent, $config->caCert);
    }

    public function testWithClientCertFromFiles(): void
    {
        $caContent = '-----BEGIN CERTIFICATE-----\ntest-ca-cert\n-----END CERTIFICATE-----';
        $certContent = '-----BEGIN CERTIFICATE-----\ntest-client-cert\n-----END CERTIFICATE-----';
        $keyContent = '-----BEGIN PRIVATE KEY-----\ntest-client-key\n-----END PRIVATE KEY-----';
        $caPath = $this->tempDir . '/ca.crt';
        $certPath = $this->tempDir . '/client.crt';
        $keyPath = $this->tempDir . '/client.key';
        file_put_contents($caPath, $caContent);
        file_put_contents($certPath, $certContent);
        file_put_contents($keyPath, $keyContent);

        $config = (new TlsConfigBuilder())
            ->withCaCert($caPath)
            ->withClientCert($certPath, $keyPath)
            ->build();

        $this->assertSame($certContent, $config->clientCert);
        $this->assertSame($keyContent, $config->clientKey);
    }

    public function testBuildReturnsEmptyConfig(): void
    {
        $config = (new TlsConfigBuilder())->build();

        $this->assertNull($config->caCert);
        $this->assertNull($config->clientCert);
        $this->assertNull($config->clientKey);
        $this->assertFalse($config->isEnabled());
    }

    // ========================================================================
    // New explicit methods: withCaCertFile() / withCaCertPem()
    // ========================================================================

    public function testWithCaCertFileReadsFromPath(): void
    {
        $content = '-----BEGIN CERTIFICATE-----\nfile-content\n-----END CERTIFICATE-----';
        $path = $this->tempDir . '/ca.pem';
        file_put_contents($path, $content);

        $config = (new TlsConfigBuilder())
            ->withCaCertFile($path)
            ->build();

        $this->assertSame($content, $config->caCert);
    }

    public function testWithCaCertFileThrowsOnNonExistentPath(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Cannot read TLS file');

        (new TlsConfigBuilder())
            ->withCaCertFile($this->tempDir . '/nonexistent.pem');
    }

    public function testWithCaCertPemStoresInlineContent(): void
    {
        $pem = '-----BEGIN CERTIFICATE-----inline-pem-content-----END CERTIFICATE-----';

        $config = (new TlsConfigBuilder())
            ->withCaCertPem($pem)
            ->build();

        $this->assertSame($pem, $config->caCert);
    }

    public function testWithClientCertFileReadsFromPaths(): void
    {
        $caContent = '-----BEGIN CERTIFICATE-----\nca-content\n-----END CERTIFICATE-----';
        $certContent = '-----BEGIN CERTIFICATE-----\ncert-content\n-----END CERTIFICATE-----';
        $keyContent = '-----BEGIN PRIVATE KEY-----\nkey-content\n-----END PRIVATE KEY-----';
        $caPath = $this->tempDir . '/ca.crt';
        $certPath = $this->tempDir . '/client.crt';
        $keyPath = $this->tempDir . '/client.key';
        file_put_contents($caPath, $caContent);
        file_put_contents($certPath, $certContent);
        file_put_contents($keyPath, $keyContent);

        $config = (new TlsConfigBuilder())
            ->withCaCertFile($caPath)
            ->withClientCertFile($certPath, $keyPath)
            ->build();

        $this->assertSame($certContent, $config->clientCert);
        $this->assertSame($keyContent, $config->clientKey);
    }

    public function testWithClientCertPemStoresInlineContent(): void
    {
        $caPem = '-----BEGIN CERTIFICATE-----\ninline-ca-pem\n-----END CERTIFICATE-----';
        $certPem = '-----BEGIN CERTIFICATE-----\ninline-client-cert\n-----END CERTIFICATE-----';
        $keyPem = '-----BEGIN PRIVATE KEY-----\ninline-client-key\n-----END PRIVATE KEY-----';

        $config = (new TlsConfigBuilder())
            ->withCaCertPem($caPem)
            ->withClientCertPem($certPem, $keyPem)
            ->build();

        $this->assertSame($certPem, $config->clientCert);
        $this->assertSame($keyPem, $config->clientKey);
    }

    // ========================================================================
    // Security: path traversal protection
    // ========================================================================

    public function testPathTraversalViaDotDotIsRejected(): void
    {
        $this->expectException(InvalidArgumentException::class);

        // Attempt to traverse with a path that resolves outside allowed dirs
        // Note: /etc/passwd has no .pem/.crt/.key extension, so it will be
        // rejected at the extension validation step
        (new TlsConfigBuilder())
            ->withCaCertFile($this->tempDir . '/../../../../etc/passwd');
    }

    public function testPathTraversalWithAllowedExtensionIsRejectedByRealpath(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Cannot read TLS file');

        // Use .pem extension to pass extension validation, but the path
        // doesn't exist so realpath() returns false
        (new TlsConfigBuilder())
            ->withCaCertFile($this->tempDir . '/../../../../etc/hosts.pem');
    }

    public function testSymlinkIsResolvedAndValidated(): void
    {
        // Create a target file with allowed extension
        $realContent = '-----BEGIN CERTIFICATE-----\nreal-cert-content\n-----END CERTIFICATE-----';
        $realPath = $this->tempDir . '/real.crt';
        file_put_contents($realPath, $realContent);

        // Create a symlink pointing to the real file
        $linkPath = $this->tempDir . '/link.crt';
        symlink($realPath, $linkPath);

        // The symlink should be resolved by realpath() and read successfully
        $config = (new TlsConfigBuilder())
            ->withCaCertFile($linkPath)
            ->build();

        $this->assertSame($realContent, $config->caCert);
    }

    public function testBaseDirectoryRestrictionRejectsOutsidePath(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('outside the allowed base directory');

        // The outside fixture lives in its own sibling sandbox, removed in
        // tearDown(); it must never land directly in sys_get_temp_dir().
        $this->outsideDir = $this->tempDir . '-outside';
        mkdir($this->outsideDir, 0o777, true);
        $outsidePath = $this->outsideDir . '/outside.crt';
        file_put_contents($outsidePath, 'outside-content');

        // The file exists but is outside the allowed base directory
        (new TlsConfigBuilder())
            ->withCaCertFile($outsidePath, $this->tempDir);
    }

    public function testBaseDirectoryRestrictionRejectsSiblingPrefixPath(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('outside the allowed base directory');

        // The sibling directory shares the base directory's name prefix but is
        // not inside it, so a plain str_starts_with() test would let it pass.
        $baseDir = $this->tempDir . '/certs';
        $siblingDir = $this->tempDir . '/certs-attacker';
        mkdir($baseDir, 0o777, true);
        mkdir($siblingDir, 0o777, true);
        $siblingPath = $siblingDir . '/ca.pem';
        file_put_contents($siblingPath, '-----BEGIN CERTIFICATE-----\nevil\n-----END CERTIFICATE-----');

        (new TlsConfigBuilder())
            ->withCaCertFile($siblingPath, $baseDir);
    }

    public function testBaseDirectoryRestrictionAllowsNestedPath(): void
    {
        $content = '-----BEGIN CERTIFICATE-----\nnested-content\n-----END CERTIFICATE-----';
        $baseDir = $this->tempDir . '/certs';
        mkdir($baseDir . '/sub', 0o777, true);
        $path = $baseDir . '/sub/ca.pem';
        file_put_contents($path, $content);

        $config = (new TlsConfigBuilder())
            ->withCaCertFile($path, $baseDir)
            ->build();

        $this->assertSame($content, $config->caCert);
    }

    public function testBaseDirectoryRestrictionAcceptsTrailingSeparator(): void
    {
        $content = '-----BEGIN CERTIFICATE-----\ntrailing-content\n-----END CERTIFICATE-----';
        $baseDir = $this->tempDir . '/certs';
        mkdir($baseDir, 0o777, true);
        $path = $baseDir . '/ca.pem';
        file_put_contents($path, $content);

        $config = (new TlsConfigBuilder())
            ->withCaCertFile($path, $baseDir . DIRECTORY_SEPARATOR)
            ->build();

        $this->assertSame($content, $config->caCert);
    }

    public function testBaseDirectoryRestrictionAllowsInsidePath(): void
    {
        $content = '-----BEGIN CERTIFICATE-----\ninside-content\n-----END CERTIFICATE-----';
        $path = $this->tempDir . '/inside.crt';
        file_put_contents($path, $content);

        $config = (new TlsConfigBuilder())
            ->withCaCertFile($path, $this->tempDir)
            ->build();

        $this->assertSame($content, $config->caCert);
    }

    // ========================================================================
    // Security: exception does not leak filesystem path
    // ========================================================================

    public function testExceptionOnNonExistentFileDoesNotLeakPath(): void
    {
        $caught = false;
        try {
            (new TlsConfigBuilder())
                ->withCaCertFile($this->tempDir . '/secret.pem');
        } catch (InvalidArgumentException $e) {
            $caught = true;
            $this->assertStringNotContainsString($this->tempDir, $e->getMessage());
            $this->assertStringNotContainsString('secret.pem', $e->getMessage());
        }

        $this->assertTrue($caught, 'Expected InvalidArgumentException was not thrown');
    }

    public function testExceptionOnUnreadableFileDoesNotLeakPath(): void
    {
        $path = $this->tempDir . '/unreadable.crt';
        file_put_contents($path, 'content');
        chmod($path, 0o000);

        // Root (uid 0) can read any file regardless of permissions,
        // so the test is not meaningful in that environment.
        if (@file_get_contents($path) !== false) {
            chmod($path, 0o644);
            $this->markTestSkipped('Running as root — chmod 0000 has no effect');
        }

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Cannot read TLS file');

        // The path must not leak: readFile() checks is_readable() before reading,
        // so no PHP warning carrying the resolved path is emitted.
        try {
            (new TlsConfigBuilder())
                ->withCaCertFile($path);
        } finally {
            // Restore the mode, so the fixture never outlives the test.
            chmod($path, 0o644);
        }
    }

    // ========================================================================
    // Validation: disallowed file extension
    // ========================================================================

    public function testDisallowedExtensionThrowsInvalidArgumentException(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('disallowed extension');

        $path = $this->tempDir . '/ca.txt';
        file_put_contents($path, 'content');

        (new TlsConfigBuilder())->withCaCert($path);
    }

    public function testDisallowedExtensionForClientCertThrows(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('disallowed extension');

        $certPath = $this->tempDir . '/client.xml';
        $keyPath = $this->tempDir . '/client.key';
        file_put_contents($certPath, 'cert');
        file_put_contents($keyPath, 'key');

        (new TlsConfigBuilder())->withClientCert($certPath, $keyPath);
    }

    public function testDisallowedExtensionForClientKeyThrows(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('disallowed extension');

        $certPath = $this->tempDir . '/client.crt';
        $keyPath = $this->tempDir . '/client.json';
        file_put_contents($certPath, 'cert');
        file_put_contents($keyPath, 'key');

        (new TlsConfigBuilder())->withClientCert($certPath, $keyPath);
    }

    // ========================================================================
    // Validation: disallowed extension with explicit file method
    // ========================================================================

    public function testDisallowedExtensionOnWithCaCertFileThrows(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('disallowed extension');

        $path = $this->tempDir . '/ca.txt';
        file_put_contents($path, 'content');

        (new TlsConfigBuilder())->withCaCertFile($path);
    }

    // ========================================================================
    // Allowed extensions (positive tests)
    // ========================================================================

    public function testWithCaCertFromPemFile(): void
    {
        $content = '-----BEGIN CERTIFICATE-----\npem-content\n-----END CERTIFICATE-----';
        $path = $this->tempDir . '/ca.pem';
        file_put_contents($path, $content);

        $config = (new TlsConfigBuilder())->withCaCert($path)->build();

        $this->assertSame($content, $config->caCert);
    }

    public function testWithCaCertFromKeyFile(): void
    {
        $content = '-----BEGIN PRIVATE KEY-----\nkey-content\n-----END PRIVATE KEY-----';
        $path = $this->tempDir . '/ca.key';
        file_put_contents($path, $content);

        $config = (new TlsConfigBuilder())->withCaCert($path)->build();

        $this->assertSame($content, $config->caCert);
    }

    // ========================================================================
    // Method chaining
    // ========================================================================

    public function testMethodChaining(): void
    {
        $caContent = '-----BEGIN CERTIFICATE-----\nca-content\n-----END CERTIFICATE-----';
        $certContent = '-----BEGIN CERTIFICATE-----\ncert-content\n-----END CERTIFICATE-----';
        $keyContent = '-----BEGIN PRIVATE KEY-----\nkey-content\n-----END PRIVATE KEY-----';
        $caPath = $this->tempDir . '/ca.crt';
        $certPath = $this->tempDir . '/client.crt';
        $keyPath = $this->tempDir . '/client.key';
        file_put_contents($caPath, $caContent);
        file_put_contents($certPath, $certContent);
        file_put_contents($keyPath, $keyContent);

        $config = (new TlsConfigBuilder())
            ->withCaCertFile($caPath)
            ->withClientCertFile($certPath, $keyPath)
            ->build();

        $this->assertSame($caContent, $config->caCert);
        $this->assertSame($certContent, $config->clientCert);
        $this->assertSame($keyContent, $config->clientKey);
    }

    public function testWithCaCertFileWithBaseDir(): void
    {
        $content = '-----BEGIN CERTIFICATE-----\ncert-content\n-----END CERTIFICATE-----';
        $path = $this->tempDir . '/sub/ca.crt';
        mkdir($this->tempDir . '/sub', 0o777, true);
        file_put_contents($path, $content);

        $config = (new TlsConfigBuilder())
            ->withCaCertFile($path, $this->tempDir)
            ->build();

        $this->assertSame($content, $config->caCert);
    }

    // ========================================================================
    // SEC-02 regression: guessing must fail loudly, PEM validation
    // ========================================================================

    public function testWithCaCertNonExistentPathThrowsInsteadOfTreatingAsPem(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('looks like a file path but the file does not exist or is not readable');

        (new TlsConfigBuilder())->withCaCert($this->tempDir . '/nonexistent-ca.crt');
    }

    public function testWithCaCertUnreadablePathThrowsInsteadOfTreatingAsPem(): void
    {
        $path = $this->tempDir . '/unreadable-ca.crt';
        file_put_contents($path, "-----BEGIN CERTIFICATE-----\ncontent\n-----END CERTIFICATE-----");
        chmod($path, 0o000);

        if (@file_get_contents($path) !== false) {
            chmod($path, 0o644);
            $this->markTestSkipped('Running as root — chmod 0000 has no effect');
        }

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('looks like a file path but the file does not exist or is not readable');

        try {
            (new TlsConfigBuilder())->withCaCert($path);
        } finally {
            // Restore the mode, so the fixture never outlives the test.
            chmod($path, 0o644);
        }
    }

    public function testWithCaCertNonPemStringThrows(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('does not contain PEM data');

        // Explicit PEM path bypasses the path-guessing, so a non-PEM body is
        // validated by TlsConfig at build() time.
        (new TlsConfigBuilder())->withCaCertPem('not-a-pem-string')->build();
    }

    public function testWithClientCertNonPemStringThrows(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('does not contain PEM data');

        (new TlsConfigBuilder())->withClientCertPem('not-a-cert', 'not-a-key')->build();
    }

    public function testWithCaCertPemStringContainingPemHeaderPasses(): void
    {
        $pem = "-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A\n-----END CERTIFICATE-----";

        $config = (new TlsConfigBuilder())->withCaCert($pem)->build();

        $this->assertSame($pem, $config->caCert);
    }

    // ========================================================================
    // Issue #688: a mixed client pair raises one message, whatever the shape
    // ========================================================================

    public function testMixedClientPairWithInlineCertAndExistingFilePathThrows(): void
    {
        $keyPath = $this->tempDir . '/client.key';
        file_put_contents($keyPath, '-----BEGIN PRIVATE KEY-----\nkey\n-----END PRIVATE KEY-----');

        $certPem = '-----BEGIN CERTIFICATE-----\ninline-cert\n-----END CERTIFICATE-----';

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage(sprintf(self::MIXED_CLIENT_PAIR_MESSAGE, 'inline PEM', 'a file path'));

        (new TlsConfigBuilder())->withClientCert($certPem, $keyPath);
    }

    public function testMixedClientPairWithExistingFilePathAndInlineKeyThrows(): void
    {
        $certPath = $this->tempDir . '/client.crt';
        file_put_contents($certPath, '-----BEGIN CERTIFICATE-----\ncert\n-----END CERTIFICATE-----');

        $keyPem = '-----BEGIN PRIVATE KEY-----\ninline-key\n-----END PRIVATE KEY-----';

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage(sprintf(self::MIXED_CLIENT_PAIR_MESSAGE, 'a file path', 'inline PEM'));

        (new TlsConfigBuilder())->withClientCert($certPath, $keyPem);
    }

    /**
     * The message must not depend on whether the path half of the pair exists:
     * before issue #688 a missing path raised the generic missing-file message
     * while an existing one raised the disallowed-extension message.
     */
    public function testMixedClientPairWithMissingFilePathRaisesTheSameMessage(): void
    {
        $certPem = '-----BEGIN CERTIFICATE-----\ninline-cert\n-----END CERTIFICATE-----';

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage(sprintf(self::MIXED_CLIENT_PAIR_MESSAGE, 'inline PEM', 'a file path'));

        (new TlsConfigBuilder())->withClientCert($certPem, $this->tempDir . '/missing.key');
    }

    public function testMixedClientPairMessageDoesNotLeakThePath(): void
    {
        $certPem = '-----BEGIN CERTIFICATE-----\ninline-cert\n-----END CERTIFICATE-----';

        try {
            (new TlsConfigBuilder())->withClientCert($certPem, $this->tempDir . '/missing.key');
            $this->fail('Expected InvalidArgumentException was not thrown');
        } catch (InvalidArgumentException $e) {
            $this->assertStringNotContainsString($this->tempDir, $e->getMessage());
            $this->assertStringNotContainsString('missing.key', $e->getMessage());
        }
    }

    public function testClientPairGivenAsTwoInlinePemValuesStillWorks(): void
    {
        $caPem = '-----BEGIN CERTIFICATE-----\ninline-ca\n-----END CERTIFICATE-----';
        $certPem = '-----BEGIN CERTIFICATE-----\ninline-cert\n-----END CERTIFICATE-----';
        $keyPem = '-----BEGIN PRIVATE KEY-----\ninline-key\n-----END PRIVATE KEY-----';

        $config = (new TlsConfigBuilder())
            ->withCaCertPem($caPem)
            ->withClientCert($certPem, $keyPem)
            ->build();

        $this->assertSame($certPem, $config->clientCert);
        $this->assertSame($keyPem, $config->clientKey);
    }

    // ========================================================================
    // Cleanup: the temporary directory must not survive the test
    // ========================================================================

    public function testTearDownRemovesNestedDirectoriesAndUnreadableFiles(): void
    {
        $nested = $this->tempDir . '/sub/deeper';
        mkdir($nested, 0o777, true);
        $file = $nested . '/unreadable.crt';
        file_put_contents($file, 'content');
        chmod($file, 0o000);

        $this->tearDown();

        $this->assertDirectoryDoesNotExist($this->tempDir);
    }

    /**
     * Remove a directory with everything in it.
     *
     * The directory itself is removed as well, sub-directories are removed
     * recursively (a plain unlink() cannot delete a directory), and every file
     * is made readable again first, so a fixture that was made unreadable on
     * purpose cannot survive the cleanup and leave the temporary directory
     * behind.
     */
    private function removeTree(string $dir): void
    {
        if (!is_dir($dir)) {
            return;
        }

        chmod($dir, 0o755);

        $entries = scandir($dir);
        if ($entries === false) {
            return;
        }

        foreach ($entries as $entry) {
            if ($entry === '.' || $entry === '..') {
                continue;
            }

            $path = $dir . '/' . $entry;

            // A symlink is removed as a link, never followed into its target.
            if (is_link($path)) {
                unlink($path);
                continue;
            }

            if (is_dir($path)) {
                $this->removeTree($path);
                continue;
            }

            chmod($path, 0o644);
            unlink($path);
        }

        rmdir($dir);
    }
}
