package fs

import (
	"fmt"
	"os"
	"strings"
)

// MachineID 获取机器Id，如果无法获取则使用主机名
func MachineID() (string, error) {
	machineID, err := getMachineIdFromFile("/etc/machine-id")
	if err == nil && machineID != "" {
		return machineID, nil
	}

	machineID, err = getMachineIdFromFile("/sys/class/dmi/id/product_uuid")
	if err == nil && machineID != "" {
		return machineID, nil
	}

	hostname, err := os.Hostname()
	if err != nil {
		return "", fmt.Errorf("unable to get machine-id and hostname: %w", err)
	}

	return hostname, nil
}

// getMachineIdFromFile 从指定文件读取 machine-id
func getMachineIdFromFile(filePath string) (string, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return "", err
	}

	machineID := strings.TrimSpace(string(data))
	if machineID == "" {
		return "", fmt.Errorf("machine-id file %s is empty", filePath)
	}

	return machineID, nil
}
