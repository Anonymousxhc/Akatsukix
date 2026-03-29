package main

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
)

func encryptAES(text string) (string, error) {
	iv := make([]byte, 16)
	if _, err := io.ReadFull(rand.Reader, iv); err != nil {
		return "", err
	}

	block, err := aes.NewCipher(cfg.EncryptKey)
	if err != nil {
		return "", err
	}

	padLen := 16 - (len(text) % 16)
	padded := make([]byte, len(text)+padLen)
	copy(padded, []byte(text))
	for i := len(text); i < len(padded); i++ {
		padded[i] = byte(padLen)
	}

	encrypted := make([]byte, len(padded))
	mode := cipher.NewCBCEncrypter(block, iv)
	mode.CryptBlocks(encrypted, padded)

	return hex.EncodeToString(iv) + ":" + hex.EncodeToString(encrypted), nil
}

func decryptAES(data string) (string, error) {
	parts := strings.SplitN(data, ":", 2)
	if len(parts) != 2 {
		return "", errors.New("invalid encrypted data format")
	}

	iv, err := hex.DecodeString(parts[0])
	if err != nil {
		return "", fmt.Errorf("invalid IV: %w", err)
	}
	encrypted, err := hex.DecodeString(parts[1])
	if err != nil {
		return "", fmt.Errorf("invalid ciphertext: %w", err)
	}

	block, err := aes.NewCipher(cfg.EncryptKey)
	if err != nil {
		return "", err
	}

	decrypted := make([]byte, len(encrypted))
	mode := cipher.NewCBCDecrypter(block, iv)
	mode.CryptBlocks(decrypted, encrypted)

	padLen := int(decrypted[len(decrypted)-1])
	if padLen > 16 || padLen == 0 {
		return "", errors.New("invalid padding")
	}
	return string(decrypted[:len(decrypted)-padLen]), nil
}

type KotakCreds struct {
	AccessToken  string
	MobileNumber string
	Mpin         string
	Ucc          string
}

func decryptCredentials(row map[string]interface{}) (*KotakCreds, error) {
	at, _ := row["access_token"].(string)
	mob, _ := row["mobile_number"].(string)
	if at == "" || mob == "" {
		return nil, errors.New("no credentials")
	}

	accessToken, err := decryptAES(at)
	if err != nil {
		return nil, err
	}
	mobileNumber, err := decryptAES(mob)
	if err != nil {
		return nil, err
	}
	mpinEnc, _ := row["mpin"].(string)
	mpin, err := decryptAES(mpinEnc)
	if err != nil {
		return nil, err
	}
	uccEnc, _ := row["ucc"].(string)
	ucc, err := decryptAES(uccEnc)
	if err != nil {
		return nil, err
	}

	return &KotakCreds{
		AccessToken:  accessToken,
		MobileNumber: mobileNumber,
		Mpin:         mpin,
		Ucc:          ucc,
	}, nil
}
