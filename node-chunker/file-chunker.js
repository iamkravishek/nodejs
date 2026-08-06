const fs = require('fs');
const {Writable, Transform} = require('stream');


console.log("Setting u the custom writable Stream");

//transform stream
const upperCaseTransform = new Transform({
    transform(chunk, encoding, callback){
        const transformData = chunk.toString().toUpperCase();

        this.push(transformData);
        callback();
    }
});

//readable stream
const readableStream = fs.createReadStream('input.txt', {
    highWaterMark : 64*1024
})


//writeable stream
const writeableStream = new Writable({
    /*
    Mistake 1 : console.log will freeze terminal  

    Mistake 2 : Because the write function only calls callback() without actually doing anything with the chunk, 
                all 1,000,000 strings you write are instantly thrown away in memory. 
                If your goal was to write these 1,000,000 strings into a physical file, 
                we need to connect this stream to a real file on your hard drive using fs.createWriteStream

    Mistake 3 : for loop is sync task, it will block the JS single thread, buffer will overflow if hard disk couldn't keep up 
                once internal buffers fills up then writableStream.write() will start returning false

    console.log("Writing :", chunk.toString());
    write(chunk, encoding, callback){
        callback();
    }
    */
     
    //In Node.js, highWaterMark is the size limit of the stream's internal memory buffer
    highWaterMark : 100,

    write(chunk, encoding, callback){
        fs.appendFile('output.txt', chunk, (err)=>{
            if(err){
                return callback(err);
            }
            setTimeout(()=>{
                //delay to handle the buffer overflow
               callback();
            }, 5)
        })
    }

});

/*
  Mistake 1 : export default is ESM syntax , use module.exports in CJS => every JS file is considered as Module



 export default function addOutput(){
   for(let i=0; i < 1000000; i++){
        writeableStream.write("hey there I am starting nodejS code , let's crack it");
    }

    //last chunck 
    writeableStream.end('!');

    console.log("🎉 Successfully wrote 1,000,000 chunks and closed the stream!");

 }
*/


function addOutput() {
    // 1. Freshly clear the output.txt file to start clean
    fs.writeFileSync('output.txt', ''); 
    console.log("Starting the memory-safe file chunker pipeline...");

    let totalBytesProcessed = 0;
    let backpressureCount = 0;

    // Read from input.txt and feed the data directly into our uppercase transformer
    readableStream.on('data', (chunk) => {
        const canContinue = upperCaseTransform.write(chunk);
        
        // If the Transform stream's buffer fills up, pause our file reader
        if (!canContinue) {
            readableStream.pause();
        }
    });

    // Once the Transform stream drains, resume reading the file
    upperCaseTransform.on('drain', () => {
        readableStream.resume();
    });

    // When the transformer emits an uppercase chunk, write it to output.txt
    upperCaseTransform.on('data', (transformedChunk) => {
        totalBytesProcessed += transformedChunk.length;

        // Write to our custom writable stream
        const canContinue = writeableStream.write(transformedChunk);

        // If the writer's buffer (100 bytes) fills up, we must trigger backpressure!
        if (!canContinue) {
            backpressureCount++;
            console.log(`Backpressure triggered! Writer buffer full. Pausing reader... (Count: ${backpressureCount})`);
            
            // Pause the file reader to stop reading more chunks from the disk
            readableStream.pause();

            // Listen for the 'drain' event ONCE to resume when the buffer empties
            writeableStream.once('drain', () => {
                console.log("💧 Buffer drained. Resuming reader...");
                readableStream.resume();
            });
        }
    });


    // When the file reader finishes reading input.txt completely
    readableStream.on('end', () => {
        upperCaseTransform.end(); // Tell the transformer we are done
    });

    // When the transformer finishes converting everything
    upperCaseTransform.on('end', () => {
        writeableStream.end(); // Tell our writer to finalize the file
    });

    // When our writer is completely finished saving output.txt
    writeableStream.on('finish', () => {
        console.log("FILE CHUNKING COMPLETE!");
        console.log(`Total Bytes Processed: ${(totalBytesProcessed / (1024 * 1024)).toFixed(2)} MB`);
        
    });
}


module.exports = addOutput;



