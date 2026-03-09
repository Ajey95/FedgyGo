package common

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"sort"
)

// ProcessTask executes the task and returns the result payload.
// Returns (intResult, listResult, boolResult, stringResult, matrixResult, error)
// This function is used by BOTH shared memory and message passing fog workers.
func ProcessTask(t Task) (int64, []int, bool, string, [][]float64, error) {
	switch t.Type {
	case TaskSquare:
		return computeSquare(t.IntPayload)
	case TaskFactorial:
		return computeFactorial(t.IntPayload)
	case TaskPrime:
		isPrime, err := computePrime(t.IntPayload)
		return 0, nil, isPrime, "", nil, err
	case TaskSort:
		sorted, err := computeSort(t.ListPayload)
		return 0, sorted, false, "", nil, err
	case TaskMax:
		return computeMax(t.ListPayload)
	case TaskMin:
		return computeMin(t.ListPayload)
	case TaskHash:
		hashRes, err := computeHash(t.StringPayload, t.IntPayload)
		return 0, nil, false, hashRes, nil, err
	case TaskMatrix:
		matRes, err := computeMatrix(t.MatrixPayload)
		return 0, nil, false, "", matRes, err
	case TaskPrimeGen:
		primes, err := computePrimeGen(t.IntPayload)
		return 0, primes, false, "", nil, err
	default:
		return 0, nil, false, "", nil, fmt.Errorf("unknown task type: %s", t.Type)
	}
}

// computeSquare returns n^2; handles overflow
func computeSquare(n int) (int64, []int, bool, string, [][]float64, error) {
	if n > 3037000499 || n < -3037000499 {
		return 0, nil, false, "", nil, fmt.Errorf("input %d would cause int64 overflow on squaring", n)
	}
	result := int64(n) * int64(n)
	return result, nil, false, "", nil, nil
}

// computeFactorial returns n! iteratively. n must be 0..20 for exact int64.
func computeFactorial(n int) (int64, []int, bool, string, [][]float64, error) {
	if n < 0 {
		return 0, nil, false, "", nil, fmt.Errorf("factorial undefined for negative number: %d", n)
	}
	if n > 20 {
		// Beyond 20! overflows int64; return max int64 with warning
		return math.MaxInt64, nil, false, "", nil, fmt.Errorf("factorial(%d) overflows int64; returning MaxInt64", n)
	}
	var result int64 = 1
	for i := 2; i <= n; i++ {
		result *= int64(i)
	}
	return result, nil, false, "", nil, nil
}

// computePrime checks if n is prime
func computePrime(n int) (bool, error) {
	if n < 0 {
		return false, fmt.Errorf("prime check undefined for negative number: %d", n)
	}
	if n < 2 {
		return false, nil
	}
	if n == 2 {
		return true, nil
	}
	if n%2 == 0 {
		return false, nil
	}
	sqrtN := int(math.Sqrt(float64(n)))
	for i := 3; i <= sqrtN; i += 2 {
		if n%i == 0 {
			return false, nil
		}
	}
	return true, nil
}

// computeSort sorts a slice using stdlib sort (TimSort, O(n log n))
func computeSort(list []int) ([]int, error) {
	if len(list) == 0 {
		return nil, fmt.Errorf("cannot sort empty list")
	}
	result := make([]int, len(list))
	copy(result, list)
	sort.Ints(result)
	return result, nil
}

// computeMax returns the maximum element
func computeMax(list []int) (int64, []int, bool, string, [][]float64, error) {
	if len(list) == 0 {
		return 0, nil, false, "", nil, fmt.Errorf("cannot find max of empty list")
	}
	max := list[0]
	for _, v := range list[1:] {
		if v > max {
			max = v
		}
	}
	return int64(max), nil, false, "", nil, nil
}

// computeMin returns the minimum element
func computeMin(list []int) (int64, []int, bool, string, [][]float64, error) {
	if len(list) == 0 {
		return 0, nil, false, "", nil, fmt.Errorf("cannot find min of empty list")
	}
	min := list[0]
	for _, v := range list[1:] {
		if v < min {
			min = v
		}
	}
	return int64(min), nil, false, "", nil, nil
}

// computeHash performs SHA-256 hashing repeatedly (iterative hashing) to burn CPU cycles.
func computeHash(payload string, iterations int) (string, error) {
	if iterations <= 0 {
		return "", fmt.Errorf("hash iterations must be > 0")
	}
	data := []byte(payload)
	for i := 0; i < iterations; i++ {
		hash := sha256.Sum256(data)
		data = []byte(hex.EncodeToString(hash[:]))
	}
	return string(data), nil
}

// computeMatrix multiplies a matrix by itself (A^2). Computationally intensive for larger matrices.
func computeMatrix(matrix [][]float64) ([][]float64, error) {
	n := len(matrix)
	if n == 0 {
		return nil, fmt.Errorf("empty matrix")
	}
	for i := range matrix {
		if len(matrix[i]) != n {
			return nil, fmt.Errorf("matrix must be square")
		}
	}

	result := make([][]float64, n)
	for i := range result {
		result[i] = make([]float64, n)
		for j := 0; j < n; j++ {
			sum := 0.0
			for k := 0; k < n; k++ {
				sum += matrix[i][k] * matrix[k][j]
			}
			result[i][j] = sum
		}
	}
	return result, nil
}

// computePrimeGen finds all primes up to N using Sieve of Eratosthenes
func computePrimeGen(n int) ([]int, error) {
	if n < 2 {
		return nil, fmt.Errorf("n must be >= 2 for prime generation")
	}
	// Limit memory usage
	if n > 10000000 {
		return nil, fmt.Errorf("n=%d is too large for prime generation (limit 10M)", n)
	}

	sieve := make([]bool, n+1)
	for i := 2; i <= n; i++ {
		sieve[i] = true
	}

	for p := 2; p*p <= n; p++ {
		if sieve[p] {
			for i := p * p; i <= n; i += p {
				sieve[i] = false
			}
		}
	}

	// For very large N, only return the last 100 primes to save network bandwidth
	primes := make([]int, 0)
	for p := 2; p <= n; p++ {
		if sieve[p] {
			primes = append(primes, p)
		}
	}

	if len(primes) > 100 {
		primes = primes[len(primes)-100:]
	}
	return primes, nil
}
