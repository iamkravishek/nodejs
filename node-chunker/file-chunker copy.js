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

//  Listen to the 'finish' event to know when the file is completed and closed
writeableStream.on('finish', () => {
    console.log("🎉 File successfully saved! Check your folder for 'output.txt'.");
});


//custom stream
function addOutput(){
    let i = 200;

    // Clear or create a fresh output.txt file whenever we start addOutput()
    fs.writeFileSync('output.txt', ''); 
    console.log("🚀 Starting memory-safe file writing...");

    function write(){
        let ok = true;
        
        while(i > 0 && ok){
            i--;
            if(i === 0){
                writeableStream.end('!');
            }else{
                const chunk = "hey there I am starting nodejS code , let's crack it\n";

                ok = writeableStream.write(chunk);

                if(!ok) console.log("Backpressure triggered")
            }
        }

        if(i > 0){
            writeableStream.once('drain', () => {
                write();
            })
        }
    
    }
    write();
}


module.exports = addOutput;



