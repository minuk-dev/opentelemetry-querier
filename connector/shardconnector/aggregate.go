package shardconnector

import (
	"math"

	"github.com/minuk-dev/opentelemetry-querier/qdata"
)

// One accumulator per group and evaluation timestamp. Neumaier correction
// preserves small contributions. Halve the running state only on finite
// overflow so very small inputs retain precision on the common path.
type accumulator struct {
	count           int
	sum, correction float64
	shift           int
}

func (a *accumulator) add(operator qdata.AggOp, number float64) {
	a.count++

	switch operator {
	case qdata.AggCount:
		return
	case qdata.AggMin, qdata.AggMax:
		if a.count == 1 || math.IsNaN(a.sum) || operator == qdata.AggMin && number < a.sum ||
			operator == qdata.AggMax && number > a.sum {
			a.sum = number
		}
	default:
		a.addNumber(number)
	}
}

func (a *accumulator) addNumber(number float64) {
	number = math.Ldexp(number, -a.shift)

	next := a.sum + number
	if math.IsInf(next, 0) && !math.IsInf(a.sum, 0) && !math.IsInf(number, 0) {
		a.shift++
		a.sum /= 2
		a.correction /= 2
		number /= 2
		next = a.sum + number
	}

	switch {
	case math.IsInf(next, 0):
		a.correction = 0
	case math.Abs(a.sum) >= math.Abs(number):
		a.correction += (a.sum - next) + number
	default:
		a.correction += (number - next) + a.sum
	}

	a.sum = next
}

func (a *accumulator) value(operator qdata.AggOp) float64 {
	switch operator {
	case qdata.AggCount:
		return float64(a.count)
	case qdata.AggAvg:
		divisor := float64(a.count)

		total := a.sum + a.correction
		if math.IsInf(total, 0) && !math.IsInf(a.sum, 0) {
			return math.Ldexp(a.sum/divisor+a.correction/divisor, a.shift)
		}

		return math.Ldexp(total/divisor, a.shift)
	case qdata.AggSum:
		return math.Ldexp(a.sum+a.correction, a.shift)
	default:
		return a.sum
	}
}
