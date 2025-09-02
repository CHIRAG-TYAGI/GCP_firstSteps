import unittest
from unittest.mock import patch, MagicMock
import json
import os
from main import Pipeline, PipelineState, trigger_pipeline

class TestPipelineOrchestrator(unittest.TestCase):
    def setUp(self):
        # Set up test environment
        os.environ['FUNCTION_REGION'] = 'us-central1'
        os.environ['PROJECT_ID'] = 'test-project'
        
        self.test_event = {
            'data': {
                'bucket': 'test-bucket',
                'name': 'test/path/file.csv'
            }
        }
        
        self.test_context = MagicMock()
        
    @patch('main.Pipeline')
    async def test_trigger_pipeline(self, mock_pipeline):
        # Setup mock pipeline
        mock_pipeline_instance = MagicMock()
        mock_pipeline.return_value = mock_pipeline_instance
        mock_pipeline_instance.execute.return_value = True
        
        # Test pipeline trigger
        result = await trigger_pipeline(self.test_event, self.test_context)
        self.assertTrue(result)
        mock_pipeline_instance.execute.assert_called_once()
        
    def test_pipeline_state_transitions(self):
        state = PipelineState()
        
        # Test initial state
        self.assertEqual(state.current_state, 'INITIALIZED')
        
        # Test state transitions
        state.transition_to('VALIDATING')
        self.assertEqual(state.current_state, 'VALIDATING')
        
        state.transition_to('PROCESSING')
        self.assertEqual(state.current_state, 'PROCESSING')
        
        state.transition_to('LOADING')
        self.assertEqual(state.current_state, 'LOADING')
        
        state.transition_to('COMPLETED')
        self.assertEqual(state.current_state, 'COMPLETED')
        
        # Test invalid transition
        with self.assertRaises(ValueError):
            state.transition_to('INVALID_STATE')
            
    @patch('main.aiohttp.ClientSession')
    async def test_pipeline_execution(self, mock_session):
        # Setup mock responses
        mock_resp = MagicMock()
        mock_resp.status = 200
        mock_resp.json.return_value = {'status': 'success'}
        
        mock_session_instance = MagicMock()
        mock_session_instance.post.return_value.__aenter__.return_value = mock_resp
        mock_session.return_value.__aenter__.return_value = mock_session_instance
        
        # Create pipeline instance
        pipeline = Pipeline(
            event={'data': {'bucket': 'test-bucket', 'name': 'test.csv'}},
            context=MagicMock()
        )
        
        # Test execution
        result = await pipeline.execute()
        self.assertTrue(result)
        
        # Verify all steps were called
        self.assertEqual(pipeline.state.current_state, 'COMPLETED')
        mock_session_instance.post.assert_called()

if __name__ == '__main__':
    unittest.main()
