# frozen_string_literal: true

require 'test_helper'

module DuckDBTest
  class TableFunctionLocalInitTest < Minitest::Test
    def setup
      @database = DuckDB::Database.open
      @connection = @database.connect
      @connection.execute('SET threads=1')
    end

    def teardown
      @connection.disconnect
      @database.close
    end

    def test_local_init_data_round_trip_on_calling_thread
      table_function = build_table_function('local_round_trip')
      local_init_thread = nil
      saved_init_info = nil
      returned = nil
      table_function.local_init do |init_info|
        local_init_thread = Thread.current
        saved_init_info = init_info
        returned = init_info.public_send(:init_data=, { token: 'local' })
      end
      observed = nil
      table_function.execute do |func_info, output|
        observed = func_info.local_init_data
        output.size = 0
      end

      run_query(table_function, 'SELECT * FROM local_round_trip()')

      assert_equal({ token: 'local' }, observed)
      assert_same Thread.current, local_init_thread
      assert_same saved_init_info, returned
    end

    def test_local_init_data_is_nil_without_local_init
      table_function = build_table_function('local_without_local_init')
      observed = :unset
      table_function.execute do |func_info, output|
        observed = func_info.local_init_data
        output.size = 0
      end

      run_query(table_function, 'SELECT * FROM local_without_local_init()')

      assert_nil observed
    end

    def test_local_init_data_is_nil_when_local_init_sets_nothing
      table_function = build_table_function('local_sets_nothing')
      table_function.local_init { |_init_info| nil }
      observed = :unset
      table_function.execute do |func_info, output|
        observed = func_info.local_init_data
        output.size = 0
      end

      run_query(table_function, 'SELECT * FROM local_sets_nothing()')

      assert_nil observed
    end

    def test_local_init_data_last_set_wins
      table_function = build_table_function('local_last_set_wins')
      table_function.local_init do |init_info|
        init_info.init_data = { which: 'first' }
        init_info.init_data = { which: 'second' }
      end
      observed = nil
      table_function.execute do |func_info, output|
        observed = func_info.local_init_data
        output.size = 0
      end

      run_query(table_function, 'SELECT * FROM local_last_set_wins()')

      assert_equal({ which: 'second' }, observed)
    end

    def test_local_init_data_can_be_reset_to_nil
      table_function = build_table_function('local_reset_to_nil')
      table_function.local_init do |init_info|
        init_info.init_data = { which: 'first' }
        init_info.init_data = nil
      end
      observed = :unset
      table_function.execute do |func_info, output|
        observed = func_info.local_init_data
        output.size = 0
      end

      run_query(table_function, 'SELECT * FROM local_reset_to_nil()')

      assert_nil observed
    end

    def test_local_and_global_init_data_are_independent
      table_function = build_table_function('local_and_global')
      table_function.init { |init_info| init_info.init_data = :global }
      table_function.local_init { |init_info| init_info.init_data = :local }
      observed = nil
      table_function.execute do |func_info, output|
        observed = [func_info.init_data, func_info.local_init_data]
        output.size = 0
      end

      run_query(table_function, 'SELECT * FROM local_and_global()')

      assert_equal %i[global local], observed
    end

    def test_each_scan_gets_its_own_local_init_data
      table_function = build_table_function('local_per_scan')
      next_id = 0
      table_function.local_init do |init_info|
        init_info.init_data = { id: next_id += 1, done: false }
      end
      table_function.execute do |func_info, output|
        local = func_info.local_init_data
        if local[:done]
          output.size = 0
        else
          output.set_value(0, 0, local[:id])
          output.size = 1
          local[:done] = true
        end
      end

      rows = run_query(table_function, <<~SQL)
        SELECT value FROM local_per_scan() UNION ALL SELECT value FROM local_per_scan() ORDER BY value
      SQL

      assert_equal [[1], [2]], rows
    end

    def test_local_init_error_fails_the_query_and_later_queries_still_run
      failing = build_table_function('local_init_raises')
      failing.local_init do |init_info|
        init_info.init_data = { token: 'set before raise' }
        raise 'local init boom'
      end
      failing.execute { |_func_info, output| output.size = 0 }
      @connection.register_table_function(failing)

      error = assert_raises(DuckDB::Error) { @connection.query('SELECT * FROM local_init_raises()') }
      assert_match(/local init boom/, error.message)

      assert_equal({ token: 'after error' }, round_trip_local_init_data('local_after_error', { token: 'after error' }))
    end

    def test_init_info_creation_error_fails_the_query
      table_function = build_table_function('local_init_info_raises')
      fail_next_init_info = false
      block_ran = false
      table_function.init { |_init_info| fail_next_init_info = true }
      table_function.local_init { |_init_info| block_ran = true }
      table_function.execute { |_func_info, output| output.size = 0 }
      @connection.register_table_function(table_function)

      DuckDB::TableFunction::InitInfo.define_method(:initialize) do
        next unless fail_next_init_info

        fail_next_init_info = false
        raise 'init info boom'
      end
      begin
        error = assert_raises(DuckDB::Error) { @connection.query('SELECT * FROM local_init_info_raises()') }
      ensure
        remove_init_info_initialize
      end

      assert_match(/init info boom/, error.message)
      refute block_ran
    end

    def test_init_info_used_after_local_init_raises
      table_function = build_table_function('local_init_info_stale')
      saved_init_info = nil
      table_function.local_init do |init_info|
        saved_init_info = init_info
        init_info.init_data = { token: 'stale' }
      end
      table_function.execute { |_func_info, output| output.size = 0 }

      run_query(table_function, 'SELECT * FROM local_init_info_stale()')

      assert_raises(DuckDB::Error) { saved_init_info.init_data = { token: 'late' } }
    end

    def test_init_info_used_after_failed_local_init_raises
      table_function = build_table_function('local_init_info_stale_after_error')
      saved_init_info = nil
      table_function.local_init do |init_info|
        saved_init_info = init_info
        raise 'local init boom'
      end
      table_function.execute { |_func_info, output| output.size = 0 }
      @connection.register_table_function(table_function)

      assert_raises(DuckDB::Error) { @connection.query('SELECT * FROM local_init_info_stale_after_error()') }
      assert_raises(DuckDB::Error) { saved_init_info.init_data = { token: 'late' } }
    end

    def test_local_init_data_survives_gc_compaction
      skip 'GC.compact hangs on Windows in parallel test execution' if Gem.win_platform?

      table_function = build_table_function('local_gc_compact')
      table_function.local_init do |init_info|
        init_info.init_data = { token: 'local-compact', n: 7 }
        GC.compact
      end
      observed = nil
      table_function.execute do |func_info, output|
        GC.compact
        observed = func_info.local_init_data
        output.size = 0
      end
      @connection.register_table_function(table_function)
      GC.compact

      @connection.query('SELECT * FROM local_gc_compact()').each.to_a

      assert_equal({ token: 'local-compact', n: 7 }, observed)
    end

    def test_parallel_scan_keeps_local_init_data_per_state
      run = run_parallel_scan

      assert_equal [PARALLEL_ROWS, PARALLEL_ROWS], run[:result]
      assert_operator run[:created].size, :>=, 2
      assert(run[:seen].keys.all? { |state| run[:created].any? { |created| created.equal?(state) } })
    end

    def test_parallel_scan_never_runs_one_local_state_concurrently
      assert_equal 0, run_parallel_scan[:collisions]
    end

    def test_parallel_scan_with_local_init_still_uses_per_worker_proxies
      if ::DuckDBTest.duckdb_library_version < Gem::Version.new('1.5.0')
        skip 'per-worker proxy requires DuckDB >= 1.5.0'
      end

      threads = run_parallel_scan(min_threads: 3)[:threads]

      assert_operator threads.size, :>, 2, 'expected execute on per-worker proxy threads'
    end

    PARALLEL_CHUNKS = 64
    PARALLEL_ROWS_PER_CHUNK = 100
    PARALLEL_ROWS = PARALLEL_CHUNKS * PARALLEL_ROWS_PER_CHUNK

    private

    def run_parallel_scan(min_threads: 1)
      database = DuckDB::Database.open
      connection = database.connect
      connection.execute('SET threads=4')
      run = { created: [], seen: {}.compare_by_identity, threads: {}, collisions: 0,
              remaining: PARALLEL_CHUNKS, lock: Mutex.new,
              min_threads: min_threads, deadline: monotonic_now + 5 }
      connection.register_table_function(parallel_table_function(run))
      run[:result] = connection.query('SELECT COUNT(*), SUM(value) FROM local_parallel()').each.to_a.first
      run
    ensure
      connection&.disconnect
      database&.close
    end

    def parallel_table_function(run)
      table_function = DuckDB::TableFunction.new
      table_function.name = 'local_parallel'
      table_function.bind do |bind_info|
        bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT)
        bind_info.set_cardinality(PARALLEL_ROWS, false)
      end
      table_function.init { |init_info| init_info.max_threads = 4 }
      table_function.local_init do |init_info|
        state = { busy: false }
        run[:lock].synchronize { run[:created] << state }
        init_info.init_data = state
      end
      table_function.execute { |func_info, output| emit_parallel_chunk(run, func_info.local_init_data, output) }
      table_function
    end

    def emit_parallel_chunk(run, local, output)
      run[:threads][Thread.current] = true
      wait_for_parallel_threads(run)
      if run[:lock].synchronize { claim_parallel_chunk(run, local) }
        PARALLEL_ROWS_PER_CHUNK.times { |i| output.set_value(0, i, 1) }
        output.size = PARALLEL_ROWS_PER_CHUNK
        sleep 0.001
      else
        output.size = 0
      end
      run[:lock].synchronize { local[:busy] = false }
    end

    def claim_parallel_chunk(run, local)
      run[:seen][local] = true
      run[:collisions] += 1 if local[:busy]
      local[:busy] = true
      return if run[:remaining].zero?

      run[:remaining] -= 1
    end

    def wait_for_parallel_threads(run)
      sleep 0.01 while run[:threads].size < run[:min_threads] && monotonic_now < run[:deadline]
    end

    def monotonic_now
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end

    def build_table_function(name)
      table_function = DuckDB::TableFunction.new
      table_function.name = name
      table_function.bind { |bind_info| bind_info.add_result_column('value', DuckDB::LogicalType::BIGINT) }
      table_function.init { |_init_info| nil }
      table_function
    end

    def run_query(table_function, sql)
      @connection.register_table_function(table_function)
      @connection.query(sql).each.to_a
    end

    def remove_init_info_initialize
      verbose = $VERBOSE
      $VERBOSE = nil
      DuckDB::TableFunction::InitInfo.remove_method(:initialize)
    ensure
      $VERBOSE = verbose
    end

    def round_trip_local_init_data(name, data)
      table_function = build_table_function(name)
      table_function.local_init { |init_info| init_info.init_data = data }
      observed = nil
      table_function.execute do |func_info, output|
        observed = func_info.local_init_data
        output.size = 0
      end
      run_query(table_function, "SELECT * FROM #{name}()")
      observed
    end
  end
end
