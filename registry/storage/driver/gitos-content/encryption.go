package gitoscontent

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"io"
)

// Replace this with your base64-encoded key
const staticKeyBase64 = "csmA0s+A1ogiJk7NYehMzejsZ3VkMQNlNV4YsmEL1d0="

// encrypt takes a slice of bytes and returns encrypted data
func encrypt(data []byte) ([]byte, error) {
	// Decode the base64 key
	key, err := base64.StdEncoding.DecodeString(staticKeyBase64)
	if err != nil {
		return nil, fmt.Errorf("failed to decode key: %w", err)
	}

	// Create cipher block
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("failed to create cipher: %w", err)
	}

	// Create GCM mode
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("failed to create GCM: %w", err)
	}

	// Generate random nonce
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("failed to generate nonce: %w", err)
	}

	// Encrypt the data
	ciphertext := gcm.Seal(nonce, nonce, data, nil)

	return ciphertext, nil
}

func encryptWithStreamEncryptor(data []byte) ([]byte, error) {
	// Create a new FileEncryptor for this single block
	encryptor, err := NewFileEncryptor()
	if err != nil {
		return nil, fmt.Errorf("failed to create encryptor: %w", err)
	}

	// Encrypt the data
	ciphertext := encryptor.Encrypt(data)

	// Prepend the IV to the ciphertext (so decrypt can use it)
	result := make([]byte, 0, len(encryptor.GetIV())+len(ciphertext))
	result = append(result, encryptor.GetIV()...)
	result = append(result, ciphertext...)

	return result, nil
}

// decrypt takes encrypted data and returns the original bytes
func decrypt(encryptedData []byte) ([]byte, error) {
	// Decode the base64 key
	key, err := base64.StdEncoding.DecodeString(staticKeyBase64)
	if err != nil {
		return nil, fmt.Errorf("failed to decode key: %w", err)
	}

	// Create cipher block
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("failed to create cipher: %w", err)
	}

	// Create GCM mode
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("failed to create GCM: %w", err)
	}

	// Check minimum length
	nonceSize := gcm.NonceSize()
	if len(encryptedData) < nonceSize {
		return nil, fmt.Errorf("ciphertext too short")
	}

	// Extract nonce and ciphertext
	nonce, ciphertext := encryptedData[:nonceSize], encryptedData[nonceSize:]

	// Decrypt the data
	plaintext, err := gcm.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to decrypt: %w", err)
	}

	return plaintext, nil
}

// FileEncryptor maintains state for streaming encryption
type FileEncryptor struct {
	stream   cipher.Stream
	iv       []byte
	position int64 // Track position in the stream for consistency
}

// NewFileEncryptor creates a new encryptor for a file with a random IV
func NewFileEncryptor() (*FileEncryptor, error) {
	key, err := base64.StdEncoding.DecodeString(staticKeyBase64)
	if err != nil {
		return nil, fmt.Errorf("failed to decode key: %w", err)
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("failed to create cipher: %w", err)
	}

	// Generate random IV for this file
	iv := make([]byte, aes.BlockSize)
	if _, err := io.ReadFull(rand.Reader, iv); err != nil {
		return nil, fmt.Errorf("failed to generate IV: %w", err)
	}

	stream := cipher.NewCTR(block, iv)

	return &FileEncryptor{
		stream: stream,
		iv:     iv,
	}, nil
}

// NewFileDecryptor creates a decryptor using an existing IV
func NewFileDecryptor(iv []byte) (*FileEncryptor, error) {
	key, err := base64.StdEncoding.DecodeString(staticKeyBase64)
	if err != nil {
		return nil, fmt.Errorf("failed to decode key: %w", err)
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("failed to create cipher: %w", err)
	}

	stream := cipher.NewCTR(block, iv)

	return &FileEncryptor{
		stream: stream,
		iv:     iv,
	}, nil
}

// Encrypt encrypts data at any position in the stream
func (fe *FileEncryptor) Encrypt(data []byte) []byte {
	ciphertext := make([]byte, len(data))
	fe.stream.XORKeyStream(ciphertext, data)
	fe.position += int64(len(data))
	return ciphertext
}

// Decrypt decrypts data (same as encrypt for CTR mode)
func (fe *FileEncryptor) Decrypt(data []byte) []byte {
	plaintext := make([]byte, len(data))
	fe.stream.XORKeyStream(plaintext, data)
	fe.position += int64(len(data))
	return plaintext
}

// GetIV returns the IV for this file (to store with metadata)
func (fe *FileEncryptor) GetIV() []byte {
	return fe.iv
}
