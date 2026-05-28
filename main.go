package main

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"time"
)

func main() {
	// 💡 ライフサイクル管理: 5秒後にシステム全体へ安全なシャットダウン信号を送るContextを生成
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 各ステージ間を結ぶデータ通信路（パイプラインチャンネル）
	rawLogChan := make(chan string) // 生ログのストリーミング用
	alertChan := make(chan string)  // アノマリー検知アラートの集約用

	// --------------------------------------------------
	// Stage 1: Stream Producer (疑似ログの無限生成)
	// --------------------------------------------------
	go func() {
		levels := []string{"INFO", "INFO", "WARN", "ERROR"}
		for {
			// select文により、Contextからの終了信号を最優先で多重待ち受ける
			select {
			case <-ctx.Done():
				// 親プロセスからの終了要求（タイムアウト）を検知した場合、上流から順にクローズ
				close(rawLogChan)
				return
			default:
				logType := levels[rand.Intn(len(levels))]
				logMsg := fmt.Sprintf("[%s] サーバーアクセス発生 (%s)", logType, time.Now().Format("15:04:05"))
				rawLogChan <- logMsg
				time.Sleep(200 * time.Millisecond) // 200ms間隔で高頻度ストリームを生成
			}
		}
	}()

	// --------------------------------------------------
	// Stage 2: Stream Processor (リアルタイム・アノマリー検知エンジン)
	// --------------------------------------------------
	go func() {
		// 移動窓（Windowing）の代わりに、簡易的なスコアリングによる内部状態（State）を管理
		errorCount := 0

		// 上流の rawLogChan からデータが流入し続ける限りリアルタイムに解析
		for log := range rawLogChan {
			fmt.Println("[監視モニター]", log)

			// ログレベルに応じた動的なメトリクススコアリング
			if strings.Contains(log, "[ERROR]") {
				errorCount++
			} else {
				if errorCount > 0 {
					errorCount-- // 正常ログの受信による危険度の段階的下方冷却（クールダウン）
				}
			}

			// 閾値（Threshold）判定: 危険度が2以上の状態を検知した場合、アノマリーと判定
			if errorCount >= 2 {
				alertMsg := fmt.Sprintf("🚨 【緊急アラート】短時間にERRORが連続発生しています！(現在の危険度: %d)", errorCount)
				alertChan <- alertMsg
			}
		}
		// 上流が閉じたら、自身のステージの責務として下流のチャンネルをクローズ
		close(alertChan)
	}()

	// --------------------------------------------------
	// Stage 3: Stream Consumer (アラート出力・シンク処理)
	// --------------------------------------------------
	fmt.Println("--- リアルタイム・アノマリー検知システム 起動 ---")

	// アラートの非同期リスナー（ANSI Escape Codeによる視覚的ハイライト出力）
	go func() {
		for alert := range alertChan {
			fmt.Println("\x1b[31m" + alert + "\x1b[0m") // ターミナル上で赤色に装飾して出力
		}
	}()

	// メインの実行スレッドはContextのシグナル（タイムアウト）を検知するまで安全にブロック（待機）
	<-ctx.Done()
	fmt.Println("[Main] 制限時間に達しました。シャットダウンプロセスを開始します。")

	// 非同期ゴルーチンのクローズ処理とバッファ書き出しの猶予として短いウェイトを挿入
	time.Sleep(200 * time.Millisecond)
	fmt.Println("--- 全システムが安全にシャットダウンされました ---")
}
