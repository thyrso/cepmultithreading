package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
)

const (
	timeout = 1 * time.Second

	// Endpoints
	brasilAPIBase = "https://brasilapi.com.br/api/cep/v1/"
	viaCEPBase    = "https://viacep.com.br/ws/"
)

// Estruturas das APIs
type brasilAPIResp struct {
	CEP          string `json:"cep"`
	State        string `json:"state"`
	City         string `json:"city"`
	Neighborhood string `json:"neighborhood"`
	Street       string `json:"street"`
	Service      string `json:"service"`
}

type viaCEPResp struct {
	CEP        string `json:"cep"`
	Logradouro string `json:"logradouro"`
	Bairro     string `json:"bairro"`
	Localidade string `json:"localidade"`
	UF         string `json:"uf"`
	Erro       bool   `json:"erro"`
}

// Resposta unificada
type Address struct {
	CEP          string
	Street       string
	Neighborhood string
	City         string
	State        string
	Source       string
}

type result struct {
	addr Address
	err  error
	src  string
}

func main() {
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "uso: %s <CEP>\nex.: %s 01153000\n", os.Args[0], os.Args[0])
	}
	flag.Parse()

	if flag.NArg() < 1 {
		flag.Usage()
		os.Exit(2)
	}
	cep := sanitizeCEP(flag.Arg(0))
	if cep == "" {
		fmt.Fprintln(os.Stderr, "CEP inválido.")
		os.Exit(2)
	}

	// Contexto com timeout de 1s para a corrida entre as duas APIs
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	// Contexto cancelável adicional: ao chegar o primeiro resultado, cancela o restante
	ctxRace, cancelRace := context.WithCancel(ctx)
	defer cancelRace()

	results := make(chan result, 2)

	go func() { results <- queryBrasilAPI(ctxRace, cep) }()
	go func() { results <- queryViaCEP(ctxRace, cep) }()

	select {
	case res := <-results:
		if res.err != nil {
			// Pode ter chegado primeiro um erro; ainda assim cancela o resto
			cancelRace()
			fmt.Fprintf(os.Stderr, "erro (%s): %v\n", res.src, res.err)
			// Tenta ver se a outra API responde ainda dentro do prazo
			select {
			case res2 := <-results:
				if res2.err != nil {
					fmt.Fprintf(os.Stderr, "erro (%s): %v\n", res2.src, res2.err)
					os.Exit(1)
				}
				printAddress(res2.addr)
				return
			case <-ctx.Done():
				fmt.Fprintf(os.Stderr, "timeout de %v atingido\n", timeout)
				os.Exit(1)
			}
		}
		// sucesso: imprime resultado
		printAddress(res.addr)
		// descarta/aborta a mais lenta
		cancelRace()
	case <-ctx.Done():
		fmt.Fprintf(os.Stderr, "timeout de %v atingido\n", timeout)
		os.Exit(1)
	}
}

func sanitizeCEP(raw string) string {
	raw = strings.TrimSpace(raw)
	raw = strings.ReplaceAll(raw, "-", "")
	raw = strings.ReplaceAll(raw, ".", "")
	if len(raw) != 8 {
		return ""
	}
	for _, r := range raw {
		if r < '0' || r > '9' {
			return ""
		}
	}
	return raw
}

func printAddress(a Address) {
	fmt.Printf("Fonte: %s\n", a.Source)
	fmt.Printf("CEP: %s\n", a.CEP)
	fmt.Printf("Logradouro: %s\n", a.Street)
	fmt.Printf("Bairro: %s\n", a.Neighborhood)
	fmt.Printf("Cidade: %s\n", a.City)
	fmt.Printf("UF: %s\n", a.State)
}

func queryBrasilAPI(ctx context.Context, cep string) result {
	url := brasilAPIBase + cep
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return result{err: err, src: "BrasilAPI"}
	}
	resp, err := (&http.Client{}).Do(req)
	if err != nil {
		return result{err: err, src: "BrasilAPI"}
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return result{err: fmt.Errorf("status %d", resp.StatusCode), src: "BrasilAPI"}
	}

	var br brasilAPIResp
	if err := json.NewDecoder(resp.Body).Decode(&br); err != nil {
		return result{err: err, src: "BrasilAPI"}
	}
	// BrasilAPI retorna "service" quando sucesso. Valida campos mínimos.
	if br.CEP == "" || br.City == "" || br.State == "" {
		return result{err: errors.New("resposta incompleta da BrasilAPI"), src: "BrasilAPI"}
	}

	addr := Address{
		CEP:          br.CEP,
		Street:       br.Street,
		Neighborhood: br.Neighborhood,
		City:         br.City,
		State:        br.State,
		Source:       "BrasilAPI",
	}
	return result{addr: addr, src: "BrasilAPI", err: nil}
}

func queryViaCEP(ctx context.Context, cep string) result {
	url := viaCEPBase + cep + "/json/"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return result{err: err, src: "ViaCEP"}
	}
	resp, err := (&http.Client{}).Do(req)
	if err != nil {
		return result{err: err, src: "ViaCEP"}
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return result{err: fmt.Errorf("status %d", resp.StatusCode), src: "ViaCEP"}
	}

	var vc viaCEPResp
	if err := json.NewDecoder(resp.Body).Decode(&vc); err != nil {
		return result{err: err, src: "ViaCEP"}
	}
	if vc.Erro {
		return result{err: errors.New("CEP não encontrado (ViaCEP)"), src: "ViaCEP"}
	}

	addr := Address{
		CEP:          vc.CEP,
		Street:       vc.Logradouro,
		Neighborhood: vc.Bairro,
		City:         vc.Localidade,
		State:        vc.UF,
		Source:       "ViaCEP",
	}
	return result{addr: addr, src: "ViaCEP", err: nil}
}
